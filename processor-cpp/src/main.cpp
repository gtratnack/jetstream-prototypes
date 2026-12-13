// Processor: durable pull consumer on EVENTS (evt.<userId>.inventory.reserve).
// "Reserves" inventory, publishes evt.<userId>.inventory.reserved, then acks.
#if __has_include(<nats/nats.h>)
#include <nats/nats.h>   // system install (libnats-dev)
#else
#include <nats.h>        // FetchContent build
#endif
#include <nlohmann/json.hpp>

#include <atomic>
#include <csignal>
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>

using json = nlohmann::json;

namespace {
std::atomic<bool> g_stop{false};
void on_signal(int) { g_stop = true; }

// RAII wrappers over the C API so cleanup is automatic.
template <auto Fn> struct Deleter { template <class T> void operator()(T* p) const { Fn(p); } };
using Conn = std::unique_ptr<natsConnection, Deleter<natsConnection_Destroy>>;
using Opts = std::unique_ptr<natsOptions, Deleter<natsOptions_Destroy>>;
using JsCtx = std::unique_ptr<jsCtx, Deleter<jsCtx_Destroy>>;
using Sub   = std::unique_ptr<natsSubscription, Deleter<natsSubscription_Destroy>>;

void check(natsStatus s, const char* what) {
  if (s != NATS_OK) throw std::runtime_error(std::string(what) + ": " + natsStatus_GetText(s));
}

std::string env(const char* k, const char* d) { const char* v = std::getenv(k); return v ? v : d; }
}  // namespace

static void publish_reserved(jsCtx* js, const json& order, const std::string& worker,
                             const std::string& request_subject) {
  // Same user token as the request: ...inventory.reserve -> ...inventory.reserved
  const std::string subject = request_subject + "d";
  json out = order;
  out["worker"] = worker;
  out["ts"] = std::chrono::duration_cast<std::chrono::milliseconds>(
                  std::chrono::system_clock::now().time_since_epoch()).count();
  const std::string body = out.dump();
  const std::string msg_id = order.value("order_id", "") + ":" + subject;

  jsPubOptions po;
  jsPubOptions_Init(&po);
  po.MsgId = msg_id.c_str();  // dedup if we crash between publish and ack

  jsPubAck* ack = nullptr;
  jsErrCode jerr = (jsErrCode)0;
  natsStatus s = js_Publish(&ack, js, subject.c_str(), body.data(),
                            (int)body.size(), &po, &jerr);
  jsPubAck_Destroy(ack);
  check(s, "publish reserved");
}

int main() {
  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);
  const std::string url = env("NATS_URL", "nats://127.0.0.1:4222");
  const std::string worker = env("WORKER_NAME", "cpp-1");

  try {
    natsConnection* rawnc = nullptr;
    const std::string seed_file = env("NATS_NKEY", "../secrets/processor.nk");
    const std::string pub_file = env("NATS_NKEY_PUB", "../secrets/processor.pub");
    std::string pub;
    if (!(std::ifstream(pub_file) >> pub))
      throw std::runtime_error("cannot read " + pub_file + " (run scripts/gen-keys.sh first)");

    natsOptions* rawopts = nullptr;
    check(natsOptions_Create(&rawopts), "options");
    Opts opts(rawopts);
    check(natsOptions_SetURL(opts.get(), url.c_str()), "url");
    check(natsOptions_SetNKeyFromSeed(opts.get(), pub.c_str(), seed_file.c_str()), "nkey");
    check(natsConnection_Connect(&rawnc, opts.get()), "connect");
    Conn nc(rawnc);

    jsCtx* rawjs = nullptr;
    check(natsConnection_JetStream(&rawjs, nc.get(), nullptr), "jetstream ctx");
    JsCtx js(rawjs);

    jsSubOptions so;
    jsSubOptions_Init(&so);
    so.Stream = "EVENTS";
    so.Config.AckPolicy = js_AckExplicit;
    so.Config.AckWait = 30LL * 1000 * 1000 * 1000;  // ns
    so.Config.MaxDeliver = 5;

    natsSubscription* rawsub = nullptr;
    jsErrCode jerr = (jsErrCode)0;
    check(js_PullSubscribe(&rawsub, js.get(), "evt.*.inventory.reserve", "processor",
                           nullptr, &so, &jerr),
          "pull subscribe (did the setup service create EVENTS?)");
    Sub sub(rawsub);

    std::cout << "processor " << worker << " running against " << url << std::endl;

    while (!g_stop) {
      natsMsgList list{};
      natsStatus s = natsSubscription_Fetch(&list, sub.get(), 8, 1000, &jerr);
      if (s == NATS_TIMEOUT) continue;  // nothing pending
      check(s, "fetch");

      for (int i = 0; i < list.Count; i++) {
        natsMsg* m = list.Msgs[i];
        try {
          json order = json::parse(std::string(natsMsg_GetData(m), natsMsg_GetDataLength(m)));
          std::cout << "reserving " << order.value("qty", 0) << " x "
                    << order.value("item", "?") << " for " << order.value("order_id", "?") << std::endl;
          std::this_thread::sleep_for(std::chrono::milliseconds(500));  // pretend work
          publish_reserved(js.get(), order, worker, natsMsg_GetSubject(m));
          natsMsg_Ack(m, nullptr);
        } catch (const json::exception& e) {
          std::cerr << "bad payload, terminating message: " << e.what() << std::endl;
          natsMsg_Term(m, nullptr);
        } catch (const std::exception& e) {
          std::cerr << "processing failed, will redeliver: " << e.what() << std::endl;
          natsMsg_Nak(m, nullptr);
        }
      }
      natsMsgList_Destroy(&list);
    }
  } catch (const std::exception& e) {
    std::cerr << "fatal: " << e.what() << std::endl;
    return 1;
  }
  nats_Close();
  return 0;
}
