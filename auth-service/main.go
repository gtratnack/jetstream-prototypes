// Auth service: logs browsers in with OIDC (Keycloak) and answers the NATS auth
// callout, turning a session cookie into per-user subject permissions.
//
// Sessions are held in memory, so a restart logs everyone out. Demo only.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
	"github.com/synadia-io/callout.go"
	"golang.org/x/oauth2"
)

const (
	sessionCookie = "nats_token" // must match websocket.token_cookie in nats-server.conf
	stateCookie   = "login_state"
	sessionTTL    = 8 * time.Hour
	loginTTL      = 5 * time.Minute
	account       = "APP"
)

// The user id becomes a subject token, so it must not contain . * > or spaces.
var safeToken = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

type session struct {
	userID, name string
	expires      time.Time
}

type login struct {
	verifier, nonce string
	expires         time.Time
}

type server struct {
	oauth    oauth2.Config
	verifier *oidc.IDTokenVerifier
	appURL   string
	secure   bool
	jwtTTL   time.Duration

	mu       sync.Mutex
	sessions map[string]session
	logins   map[string]login
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	issuer := getenv("OIDC_ISSUER", "http://localhost:8081/realms/demo")
	internal := getenv("OIDC_INTERNAL_ISSUER", issuer)
	appURL := getenv("APP_URL", "http://localhost:3000")
	jwtTTL, err := time.ParseDuration(getenv("JWT_TTL", "5m"))
	if err != nil {
		log.Fatalf("JWT_TTL: %v", err)
	}

	// Discover over the internal address while expecting the public issuer name.
	// Keycloak takes a while to boot, so wait for it rather than exiting.
	var provider *oidc.Provider
	for {
		provider, err = oidc.NewProvider(oidc.InsecureIssuerURLContext(ctx, issuer), internal)
		if err == nil {
			break
		}
		log.Printf("waiting for Keycloak: %v", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
	endpoint := provider.Endpoint()
	// The browser follows AuthURL, so it needs the public address.
	endpoint.AuthURL = strings.Replace(endpoint.AuthURL, internal, issuer, 1)

	s := &server{
		oauth: oauth2.Config{
			ClientID:    getenv("OIDC_CLIENT_ID", "orders-ui"),
			Endpoint:    endpoint,
			RedirectURL: appURL + "/auth/callback",
			Scopes:      []string{oidc.ScopeOpenID, "profile"},
		},
		appURL:   appURL,
		secure:   strings.HasPrefix(appURL, "https://"),
		jwtTTL:   jwtTTL,
		sessions: map[string]session{},
		logins:   map[string]login{},
	}
	s.verifier = provider.Verifier(&oidc.Config{ClientID: s.oauth.ClientID})

	issuerKey, err := readKey(getenv("ISSUER_SEED_FILE", "/secrets/issuer.nk"))
	if err != nil {
		log.Fatalf("issuer key: %v", err)
	}
	nkeyOpt, err := nats.NkeyOptionFromSeed(getenv("AUTH_NKEY_FILE", "/secrets/auth.nk"))
	if err != nil {
		log.Fatalf("auth nkey: %v", err)
	}
	nc, err := nats.Connect(getenv("NATS_URL", nats.DefaultURL), nkeyOpt,
		nats.Name("auth-service"), nats.MaxReconnects(-1))
	if err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer nc.Drain()

	svc, err := callout.NewAuthorizationService(nc,
		callout.Authorizer(s.authorize(issuerKey)),
		callout.ResponseSignerKey(issuerKey))
	if err != nil {
		log.Fatalf("callout: %v", err)
	}
	defer svc.Stop()

	mux := http.NewServeMux()
	mux.HandleFunc("GET /auth/login", s.login)
	mux.HandleFunc("GET /auth/callback", s.callback)
	mux.HandleFunc("GET /auth/me", s.me)
	mux.HandleFunc("POST /auth/logout", s.logout)
	hs := &http.Server{Addr: getenv("LISTEN", ":8090"), Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := hs.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http: %v", err)
		}
	}()
	log.Printf("auth service listening on %s", hs.Addr)
	<-ctx.Done()
	_ = hs.Shutdown(context.Background())
}

// authorize is called by NATS for every connection that is not an NKey service.
func (s *server) authorize(issuerKey nkeys.KeyPair) callout.AuthorizerFn {
	return func(req *jwt.AuthorizationRequest) (string, error) {
		sess, ok := s.session(req.ConnectOptions.Token)
		if !ok {
			return "", errors.New("no valid session")
		}
		uid := sess.userID

		uc := jwt.NewUserClaims(req.UserNkey)
		uc.Name = sess.name
		uc.Audience = account
		// NATS disconnects at expiry; the client reconnects and we check the session again.
		uc.Expires = min(time.Now().Add(s.jwtTTL).Unix(), sess.expires.Unix())
		// No $JS.API access: a browser can send its own commands and watch its own events only.
		uc.Pub.Allow.Add("cmd." + uid + ".order.place")
		uc.Sub.Allow.Add("evt."+uid+".>", "_INBOX_"+uid+".>")
		return uc.Encode(issuerKey)
	}
}

func (s *server) session(id string) (session, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[id]
	if ok && time.Now().After(sess.expires) {
		delete(s.sessions, id)
		return session{}, false
	}
	return sess, ok
}

func (s *server) login(w http.ResponseWriter, r *http.Request) {
	state, l := rand.Text(), login{oauth2.GenerateVerifier(), rand.Text(), time.Now().Add(loginTTL)}
	s.mu.Lock()
	for k, v := range s.logins { // drop abandoned logins
		if time.Now().After(v.expires) {
			delete(s.logins, k)
		}
	}
	s.logins[state] = l
	s.mu.Unlock()
	// The state cookie ties the callback to the browser that started the login.
	// Lax, not Strict: it must survive the redirect back from the identity provider.
	s.setCookie(w, stateCookie, state, "/auth/", int(loginTTL.Seconds()), http.SameSiteLaxMode)
	http.Redirect(w, r, s.oauth.AuthCodeURL(state, oidc.Nonce(l.nonce),
		oauth2.S256ChallengeOption(l.verifier)), http.StatusFound)
}

func (s *server) callback(w http.ResponseWriter, r *http.Request) {
	state := r.URL.Query().Get("state")
	c, err := r.Cookie(stateCookie)
	if err != nil || state == "" || c.Value != state {
		http.Error(w, "login state mismatch; start again at /auth/login", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	l, ok := s.logins[state]
	delete(s.logins, state)
	s.mu.Unlock()
	if !ok || time.Now().After(l.expires) {
		http.Error(w, "login expired; start again at /auth/login", http.StatusBadRequest)
		return
	}

	tok, err := s.oauth.Exchange(r.Context(), r.URL.Query().Get("code"), oauth2.VerifierOption(l.verifier))
	if err != nil {
		log.Printf("code exchange: %v", err)
		http.Error(w, "login failed", http.StatusUnauthorized)
		return
	}
	raw, _ := tok.Extra("id_token").(string)
	id, err := s.verifier.Verify(r.Context(), raw)
	if err != nil || id.Nonce != l.nonce || !safeToken.MatchString(id.Subject) {
		log.Printf("id token rejected: %v", err)
		http.Error(w, "login failed", http.StatusUnauthorized)
		return
	}
	var claims struct {
		Username string `json:"preferred_username"`
	}
	_ = id.Claims(&claims)

	sid := rand.Text() // opaque: the cookie carries no claims and can be revoked here
	s.mu.Lock()
	s.sessions[sid] = session{id.Subject, claims.Username, time.Now().Add(sessionTTL)}
	s.mu.Unlock()
	s.setCookie(w, sessionCookie, sid, "/", int(sessionTTL.Seconds()), http.SameSiteStrictMode)
	s.setCookie(w, stateCookie, "", "/auth/", -1, http.SameSiteLaxMode)
	log.Printf("logged in %s (%s)", claims.Username, id.Subject)
	http.Redirect(w, r, s.appURL+"/", http.StatusFound)
}

// me tells the page who it is, so it can build its subjects. No secrets here.
func (s *server) me(w http.ResponseWriter, r *http.Request) {
	c, err := r.Cookie(sessionCookie)
	if err != nil {
		http.Error(w, "not logged in", http.StatusUnauthorized)
		return
	}
	sess, ok := s.session(c.Value)
	if !ok {
		http.Error(w, "not logged in", http.StatusUnauthorized)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(map[string]string{"userId": sess.userID, "name": sess.name})
}

// logout ends the app session. Open NATS connections last until their JWT expires,
// and the Keycloak single sign-on session is left alone.
func (s *server) logout(w http.ResponseWriter, r *http.Request) {
	if c, err := r.Cookie(sessionCookie); err == nil {
		s.mu.Lock()
		delete(s.sessions, c.Value)
		s.mu.Unlock()
	}
	s.setCookie(w, sessionCookie, "", "/", -1, http.SameSiteStrictMode)
	w.WriteHeader(http.StatusNoContent)
}

func (s *server) setCookie(w http.ResponseWriter, name, value, path string, maxAge int, ss http.SameSite) {
	http.SetCookie(w, &http.Cookie{Name: name, Value: value, Path: path, MaxAge: maxAge,
		HttpOnly: true, Secure: s.secure, SameSite: ss})
}

func readKey(path string) (nkeys.KeyPair, error) {
	seed, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return nkeys.FromSeed([]byte(strings.TrimSpace(string(seed))))
}

func getenv(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
