#pragma once
#include <boost/asio.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/lexical_cast.hpp>
#include <atomic>
#include <deque>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <thread>
#include <unordered_map>
#include <vector>
#include <future>

namespace Net {

using boost::asio::ip::tcp;
using Buffer = std::vector<uint8_t>;

enum MsgType : uint8_t {
    REQUEST = 0,
    RESPONSE = 1,
    PUBLISH = 2,
    SUBSCRIBE = 3,
    UNSUBSCRIBE = 4
};

static uint32_t read_be_u32(const uint8_t* p) {
    return (uint32_t(p[0])<<24) | (uint32_t(p[1])<<16) | (uint32_t(p[2])<<8) | uint32_t(p[3]);
}
static void write_be_u32(uint8_t* p, uint32_t v) {
    p[0] = uint8_t((v>>24)&0xFF);
    p[1] = uint8_t((v>>16)&0xFF);
    p[2] = uint8_t((v>>8)&0xFF);
    p[3] = uint8_t((v)&0xFF);
}
static uint64_t read_be_u64(const uint8_t* p) {
    uint64_t v=0;
    for(int i=0;i<8;i++) v=(v<<8)|p[i];
    return v;
}
static void write_be_u64(uint8_t* p, uint64_t v) {
    for(int i=7;i>=0;i--) { p[i]=uint8_t(v&0xFF); v >>= 8; }
}

// Simple framed message builder
inline Buffer make_message(uint64_t req_id, MsgType type, const Buffer& payload) {
    uint32_t body_len = 8 + 1 + (uint32_t)payload.size();
    Buffer out;
    out.resize(4 + body_len);
    write_be_u32(out.data(), body_len);
    write_be_u64(out.data()+4, req_id);
    out[12] = uint8_t(type);
    if (!payload.empty()) std::copy(payload.begin(), payload.end(), out.begin()+13);
    return out;
}
inline Buffer make_message_str(uint64_t req_id, MsgType type, const std::string& s) {
    Buffer b(s.begin(), s.end());
    return make_message(req_id, type, b);
}

// Forward declarations
class Server;
class Client;

// --- SERVER SIDE ---

class ServerSession : public std::enable_shared_from_this<ServerSession> {
public:
    ServerSession(tcp::socket sock, Server* owner)
        : socket_(std::move(sock)), owner_(owner)
        // , strand_(socket_.get_executor())
        , strand_(boost::asio::make_strand(socket_.get_executor()))
        {}

    tcp::socket& socket() { return socket_; }
    void start();
    void deliver(Buffer &&msg);
    std::string peer() const {
        try { return socket_.remote_endpoint().address().to_string() + ":" + std::to_string(socket_.remote_endpoint().port()); }
        catch(...) { return "<unknown>"; }
    }

private:
    void do_read_header();
    void do_read_body(std::size_t body_len);
    void process_message(uint64_t req_id, MsgType type, const Buffer& payload);
    void do_write();

    tcp::socket socket_;
    Server* owner_;
    boost::asio::strand<boost::asio::io_context::executor_type> strand_;
    std::deque<Buffer> write_queue_;
    std::vector<uint8_t> header_buf_{0,0,0,0};
    Buffer body_buf_;
};

// Server that accepts connections and implements pub/sub + request/response
class Server {
public:
    using RequestHandler = std::function<Buffer(const Buffer& request, uint64_t req_id, std::shared_ptr<ServerSession> session)>;

    Server(boost::asio::io_context& ioc, uint16_t port)
        : ioc_(ioc), acceptor_(ioc, tcp::endpoint(tcp::v4(), port)) {}

    void start_accept(RequestHandler handler) {
        request_handler_ = handler;
        do_accept();
    }

    // send publish to all subscribers of topic
    void publish_to_topic(const std::string& topic, const Buffer& payload) {
        std::lock_guard<std::mutex> g(mu_);
        auto it = topics_.find(topic);
        if (it == topics_.end()) return;
        for (auto wp : it->second) {
            if (auto s = wp.lock()) {
                s->deliver(make_message_str(0, PUBLISH, std::string(topic + "\n") + std::string(payload.begin(), payload.end())));
            }
        }
    }

    // internal used by session
    void subscribe(const std::string& topic, std::shared_ptr<ServerSession> session) {
        std::lock_guard<std::mutex> g(mu_);
        topics_[topic].insert(session);
    }
    void unsubscribe(const std::string& topic, std::shared_ptr<ServerSession> session) {
        std::lock_guard<std::mutex> g(mu_);
        auto it = topics_.find(topic);
        if (it==topics_.end()) return;
        it->second.erase(session);
        if (it->second.empty()) topics_.erase(it);
    }

    RequestHandler request_handler() const { return request_handler_; }

private:
    void do_accept() {
        acceptor_.async_accept([this](boost::system::error_code ec, tcp::socket sock){
            if (!ec) {
                auto s = std::make_shared<ServerSession>(std::move(sock), this);
                s->start();
            } else {
                std::cerr<<"accept error: "<<ec.message()<<"\n";
            }
            do_accept();
        });
    }

    boost::asio::io_context& ioc_;
    tcp::acceptor acceptor_;
    RequestHandler request_handler_;
    // topic -> set of weak_ptr sessions
    std::unordered_map<std::string, std::set<std::weak_ptr<ServerSession>, std::owner_less<std::weak_ptr<ServerSession>>>> topics_;
    mutable std::mutex mu_;
};

// Implementation of ServerSession

void ServerSession::start() {
    do_read_header();
}

void ServerSession::deliver(Buffer &&msg) {
    auto self = shared_from_this();
    boost::asio::post(strand_, [this, self, m=std::move(msg)]() mutable {
        bool writing = !write_queue_.empty();
        write_queue_.push_back(std::move(m));
        if (!writing) do_write();
    });
}

void ServerSession::do_read_header() {
    auto self = shared_from_this();
    boost::asio::async_read(socket_, boost::asio::buffer(header_buf_), boost::asio::transfer_exactly(4),
        boost::asio::bind_executor(strand_, [this, self](boost::system::error_code ec, std::size_t){
            if (ec) {
                // connection closed
                // TODO: remove from topic lists
                return;
            }
            uint32_t body_len = read_be_u32(header_buf_.data());
            do_read_body(body_len);
        }));
}

void ServerSession::do_read_body(std::size_t body_len) {
    auto self = shared_from_this();
    body_buf_.resize(body_len);
    boost::asio::async_read(socket_, boost::asio::buffer(body_buf_), boost::asio::transfer_exactly(body_len),
        boost::asio::bind_executor(strand_, [this, self](boost::system::error_code ec, std::size_t){
            if (ec) {
                // closed
                return;
            }
            // parse
            uint64_t req_id = read_be_u64(body_buf_.data());
            MsgType type = static_cast<MsgType>(body_buf_[8]);
            Buffer payload;
            if (body_buf_.size() > 9) payload.insert(payload.end(), body_buf_.begin()+9, body_buf_.end());
            process_message(req_id, type, payload);
            do_read_header();
        }));
}

void ServerSession::process_message(uint64_t req_id, MsgType type, const Buffer& payload) {
    auto owner = owner_;
    if (!owner) return;

    if (type == REQUEST) {
        // call handler (synchronous) and send response
        if (owner->request_handler()) {
            Buffer resp = owner->request_handler()(payload, req_id, shared_from_this());
            if (!resp.empty()) {
                deliver(make_message(req_id, RESPONSE, resp));
            } else {
                deliver(make_message(req_id, RESPONSE, Buffer{}));
            }
        } else {
            // no handler -> echo
            deliver(make_message(req_id, RESPONSE, payload));
        }
    } else if (type == SUBSCRIBE) {
        std::string topic(payload.begin(), payload.end());
        owner->subscribe(topic, shared_from_this());
        // ack
        deliver(make_message(req_id, RESPONSE, Buffer(std::begin(topic), std::end(topic))));
    } else if (type == UNSUBSCRIBE) {
        std::string topic(payload.begin(), payload.end());
        owner->unsubscribe(topic, shared_from_this());
        deliver(make_message(req_id, RESPONSE, Buffer{}));
    } else if (type == PUBLISH) {
        // payload layout: topic + '\n' + body
        std::string s(payload.begin(), payload.end());
        auto pos = s.find('\n');
        if (pos != std::string::npos) {
            std::string topic = s.substr(0,pos);
            Buffer message(payload.begin()+pos+1, payload.end());
            owner->publish_to_topic(topic, message);
            // ack publisher
            deliver(make_message(req_id, RESPONSE, Buffer{}));
        } else {
            // malformed
            deliver(make_message(req_id, RESPONSE, Buffer{}));
        }
    } else {
        // unknown
    }
}

void ServerSession::do_write() {
    auto self = shared_from_this();
    boost::asio::async_write(socket_, boost::asio::buffer(write_queue_.front()),
        boost::asio::bind_executor(strand_, [this, self](boost::system::error_code ec, std::size_t){
            if (ec) {
                // closed
                return;
            }
            write_queue_.pop_front();
            if (!write_queue_.empty()) do_write();
        }));
}

// --- CLIENT SIDE ---

class ClientConnection : public std::enable_shared_from_this<ClientConnection> {
public:
    using PublishCallback = std::function<void(const std::string& topic, const Buffer& payload)>;

    ClientConnection(boost::asio::io_context& ioc)
        : socket_(ioc)
        // , strand_(ioc.get_executor())
        , strand_(boost::asio::make_strand(ioc))
        , read_buf_header_(4)
    {}

    tcp::socket& socket() { return socket_; }

    void start() {
        do_read_header();
    }

    void async_write(Buffer&& b) {
        auto self = shared_from_this();
        boost::asio::post(strand_, [this, self, m=std::move(b)]() mutable {
            bool writing = !write_q_.empty();
            write_q_.push_back(std::move(m));
            if (!writing) do_write();
        });
    }

    // request/response management
    std::future<Buffer> send_request(uint64_t req_id, const Buffer& payload) {
        std::promise<Buffer> p;
        auto fut = p.get_future();
        {
            std::lock_guard<std::mutex> g(mu_);
            promises_[req_id] = std::move(p);
        }
        async_write(make_message(req_id, REQUEST, payload));
        return fut;
    }

    void send_publish(uint64_t req_id, const std::string& topic, const Buffer& payload) {
        Buffer b;
        b.insert(b.end(), topic.begin(), topic.end());
        b.push_back('\n');
        b.insert(b.end(), payload.begin(), payload.end());
        async_write(make_message(req_id, PUBLISH, b));
    }

    void send_subscribe(uint64_t req_id, const std::string& topic) {
        async_write(make_message(req_id, SUBSCRIBE, Buffer(topic.begin(), topic.end())));
    }

    void send_unsubscribe(uint64_t req_id, const std::string& topic) {
        async_write(make_message(req_id, UNSUBSCRIBE, Buffer(topic.begin(), topic.end())));
    }

    void set_publish_callback(PublishCallback cb) {
        publish_cb_ = std::move(cb);
    }

private:
    void do_read_header() {
        auto self = shared_from_this();
        boost::asio::async_read(socket_, boost::asio::buffer(read_buf_header_), boost::asio::transfer_exactly(4),
            boost::asio::bind_executor(strand_, [this, self](boost::system::error_code ec, std::size_t){
                if (ec) {
                    // connection closed -> fulfill any pending promises with empty or error
                    std::lock_guard<std::mutex> g(mu_);
                    for (auto &pr: promises_) {
                        try { pr.second.set_value(Buffer{}); } catch(...) {}
                    }
                    promises_.clear();
                    return;
                }
                uint32_t body_len = read_be_u32(read_buf_header_.data());
                do_read_body(body_len);
            }));
    }

    void do_read_body(std::size_t body_len) {
        auto self = shared_from_this();
        read_buf_body_.resize(body_len);
        boost::asio::async_read(socket_, boost::asio::buffer(read_buf_body_), boost::asio::transfer_exactly(body_len),
            boost::asio::bind_executor(strand_, [this, self](boost::system::error_code ec, std::size_t){
                if (ec) {
                    std::lock_guard<std::mutex> g(mu_);
                    for (auto &pr: promises_) {
                        try { pr.second.set_value(Buffer{}); } catch(...) {}
                    }
                    promises_.clear();
                    return;
                }
                uint64_t req_id = read_be_u64(read_buf_body_.data());
                MsgType type = static_cast<MsgType>(read_buf_body_[8]);
                Buffer payload;
                if (read_buf_body_.size() > 9) payload.insert(payload.end(), read_buf_body_.begin()+9, read_buf_body_.end());
                if (type == RESPONSE) {
                    std::lock_guard<std::mutex> g(mu_);
                    auto it = promises_.find(req_id);
                    if (it != promises_.end()) {
                        it->second.set_value(std::move(payload));
                        promises_.erase(it);
                    } // else ignore
                } else if (type == PUBLISH) {
                    // payload contains "topic\nbody"
                    std::string s(payload.begin(), payload.end());
                    auto pos = s.find('\n');
                    if (pos != std::string::npos) {
                        std::string topic = s.substr(0,pos);
                        Buffer body(payload.begin()+pos+1,payload.end());
                        if (publish_cb_) publish_cb_(topic, body);
                    }
                }
                do_read_header();
            }));
    }

    void do_write() {
        auto self = shared_from_this();
        boost::asio::async_write(socket_, boost::asio::buffer(write_q_.front()),
            boost::asio::bind_executor(strand_, [this, self](boost::system::error_code ec, std::size_t){
                if (ec) {
                    // closed
                    return;
                }
                write_q_.pop_front();
                if (!write_q_.empty()) do_write();
            }));
    }

    tcp::socket socket_;
    // boost::asio::strand<boost::asio::io_context::executor_type> strand_;
    boost::asio::strand<boost::asio::any_io_executor> strand_;
    std::deque<Buffer> write_q_;
    std::vector<uint8_t> read_buf_header_;
    Buffer read_buf_body_;
    std::mutex mu_;
    std::unordered_map<uint64_t, std::promise<Buffer>> promises_;
    PublishCallback publish_cb_;
};

// High-level client that manages multiple connections
class Client {
public:
    Client(boost::asio::io_context& ioc): ioc_(ioc), next_conn_id_(1), next_req_id_(1) {}

    // connect to server - returns connection id (or 0 on failure)
    uint64_t connect(const std::string& host, uint16_t port) {
        try {
            tcp::resolver resolver(ioc_);
            auto endpoints = resolver.resolve(host, std::to_string(port));
            auto conn = std::make_shared<ClientConnection>(ioc_);
            boost::asio::connect(conn->socket(), endpoints);
            conn->start();
            uint64_t id = next_conn_id_++;
            {
                std::lock_guard<std::mutex> g(mu_);
                conns_[id] = conn;
            }
            return id;
        } catch (std::exception& e) {
            std::cerr<<"connect error: "<<e.what()<<"\n";
            return 0;
        }
    }

    // close - best effort
    void close(uint64_t conn_id) {
        std::lock_guard<std::mutex> g(mu_);
        auto it = conns_.find(conn_id);
        if (it!=conns_.end()) {
            boost::system::error_code ec;
            it->second->socket().shutdown(tcp::socket::shutdown_both, ec);
            it->second->socket().close(ec);
            conns_.erase(it);
        }
    }

    // send request, returns future for response payload
    std::future<Buffer> send_request(uint64_t conn_id, const Buffer& payload) {
        auto req_id = next_req_id_++;
        std::shared_ptr<ClientConnection> conn;
        {
            std::lock_guard<std::mutex> g(mu_);
            auto it = conns_.find(conn_id);
            if (it==conns_.end()) {
                std::promise<Buffer> p; p.set_value(Buffer{});
                return p.get_future();
            }
            conn = it->second;
        }
        return conn->send_request(req_id, payload);
    }

    // fire-and-forget publish (server ack is available via future if needed)
    void publish(uint64_t conn_id, const std::string& topic, const Buffer& payload) {
        uint64_t req_id = next_req_id_++;
        std::shared_ptr<ClientConnection> conn;
        {
            std::lock_guard<std::mutex> g(mu_);
            auto it = conns_.find(conn_id);
            if (it==conns_.end()) return;
            conn = it->second;
        }
        conn->send_publish(req_id, topic, payload);
    }

    // subscribe: provide callback invoked when server publishes on topic to this client connection.
    // returns a future that resolves with the subscribe response (ack)
    std::future<Buffer> subscribe(uint64_t conn_id, const std::string& topic, ClientConnection::PublishCallback cb) {
        uint64_t req_id = next_req_id_++;
        std::shared_ptr<ClientConnection> conn;
        {
            std::lock_guard<std::mutex> g(mu_);
            auto it = conns_.find(conn_id);
            if (it==conns_.end()) {
                std::promise<Buffer> p; p.set_value(Buffer{});
                return p.get_future();
            }
            conn = it->second;
        }
        conn->set_publish_callback(cb);
        conn->send_subscribe(req_id, topic);
        return conn->send_request(req_id, Buffer{}); // note: send_subscribe also triggers an ack; we use send_request to get the future mapping
    }

    std::future<Buffer> unsubscribe(uint64_t conn_id, const std::string& topic) {
        uint64_t req_id = next_req_id_++;
        std::shared_ptr<ClientConnection> conn;
        {
            std::lock_guard<std::mutex> g(mu_);
            auto it = conns_.find(conn_id);
            if (it==conns_.end()) {
                std::promise<Buffer> p; p.set_value(Buffer{});
                return p.get_future();
            }
            conn = it->second;
        }
        conn->send_unsubscribe(req_id, topic);
        return conn->send_request(req_id, Buffer{});
    }

private:
    boost::asio::io_context& ioc_;
    std::mutex mu_;
    std::unordered_map<uint64_t, std::shared_ptr<ClientConnection>> conns_;
    std::atomic<uint64_t> next_conn_id_;
    std::atomic<uint64_t> next_req_id_;
};

} // namespace Net
