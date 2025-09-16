#include "netlib.hpp"
#include <iostream>
#include <thread>

int main() {
    boost::asio::io_context ioc;
    // run io_context on background thread
    std::thread io_thread([&]{ ioc.run(); });

    Net::Client client(ioc);

    // Connect to two servers (run two server instances on different ports for demo)
    uint64_t c1 = client.connect("127.0.0.1", 5555);
    uint64_t c2 = client.connect("127.0.0.1", 5556);

    if (!c1 || !c2) {
        std::cerr<<"Failed to connect to servers. Start servers on ports 5555 and 5556 first.\n";
        ioc.stop();
        io_thread.join();
        return 1;
    }

    // Subscribe on server 1 to topic "news"
    auto fut_sub = client.subscribe(c1, "news", [](const std::string& topic, const Net::Buffer& payload){
        std::string p(payload.begin(), payload.end());
        std::cout<<"[CLIENT] got publish on topic="<<topic<<" payload="<<p<<"\n";
    });
    fut_sub.wait();

    // Send a request to server2
    Net::Buffer payload = {'h','e','l','l','o'};
    auto fut = client.send_request(c2, payload);
    auto resp = fut.get();
    std::cout<<"Response from server2: "<<std::string(resp.begin(), resp.end())<<"\n";

    // Publish to topic "news" on server2 (server2 should forward to its subscribers; we subscribed to server1 topic "news", so to see publish, publish to server1)
    // For demo: publish to server1 so our subscriber receives it
    client.publish(c1, "news", Net::Buffer(std::begin(std::string("breaking!")), std::end(std::string("breaking!"))));

    std::this_thread::sleep_for(std::chrono::seconds(1));
    client.close(c1);
    client.close(c2);

    ioc.stop();
    io_thread.join();
    return 0;
}
