#include "netlib.hpp"
#include <iostream>

int main(int argc, char** argv) {
    uint16_t port = 5555;
    if (argc>1) port = (uint16_t)std::atoi(argv[1]);

    boost::asio::io_context ioc(1);
    Net::Server srv(ioc, port);

    srv.start_accept([&](const Net::Buffer& req, uint64_t req_id, std::shared_ptr<Net::ServerSession> session)->Net::Buffer {
        // Very simple handler: if payload starts with "echo:" -> reply payload after colon.
        std::string s(req.begin(), req.end());
        std::cout << "[server] request from " << session->peer() << " id="<<req_id<<" payload='"<<s<<"'\n";
        if (s.rfind("echo:",0)==0) {
            std::string out = s.substr(5);
            return Net::Buffer(out.begin(), out.end());
        }
        // handle special: "publish:topic:body"
        if (s.rfind("publish:",0)==0) {
            // format publish:topic:body
            auto second = s.find(':',8);
            if (second!=std::string::npos) {
                std::string topic = s.substr(8, second-8);
                std::string body = s.substr(second+1);
                srv.publish_to_topic(topic, Net::Buffer(body.begin(), body.end()));
                return Net::Buffer(std::begin(std::string("ok")), std::end(std::string("ok")));
            }
        }
        // default: reply with "ack"
        std::string ack="ack";
        return Net::Buffer(ack.begin(), ack.end());
    });

    std::cout<<"Server listening on port "<<port<<"\n";
    ioc.run();
    return 0;
}
