// Runs RDMC's own schedule.cpp and group_send.cpp on a simulated network and prints what
// they do, in the form in which proofs/Trace.lean prints what the models do.
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <derecho/rdmc/detail/lf_helper.hpp>
#include <derecho/rdmc/detail/message.hpp>
#include <derecho/rdmc/group_send.hpp>
#include <stdexcept>
#include <string>

namespace rdmc {
std::map<std::uint16_t, std::shared_ptr<group>> groups;
std::mutex groups_lock;
}

namespace {
constexpr size_t block_size = 16;
struct Event {
    enum { ready, data, sent } kind;
    std::uint32_t from, to, immediate;
    std::vector<std::uint8_t> bytes;
};
struct Buffer {
    std::uint8_t* start;
    size_t size;
};
std::vector<Event> network;
// The group of member i has number i, so a tag names both ends.
std::map<std::pair<std::uint32_t, std::uint32_t>, std::deque<Buffer>> posted;  // by receiver and sender
struct Handlers {
    rdma::completion_handler sent, received;
};
std::vector<Handlers> handlers;
std::uint64_t number(const std::uint8_t* block) {
    std::uint64_t value;
    std::memcpy(&value, block, sizeof(value));
    return value;
}
}

namespace rdma {
memory_region::memory_region(std::uint8_t* start, size_t length) : buffer(start), size(length) {}
memory_region::memory_region(size_t length) : memory_region(new std::uint8_t[length](), length) { allocated_buffer.reset(buffer); }
message_type::message_type(const std::string&, completion_handler sent, completion_handler received, completion_handler) : tag(tag_type(handlers.size())) {
    handlers.push_back({sent, received});
}
endpoint::~endpoint() {}
endpoint::endpoint(size_t remote, bool server) : endpoint(remote, server, [](endpoint*) {}) {}
endpoint::endpoint(size_t, bool, std::function<void(endpoint*)> ready) { ready(this); }
bool endpoint::post_send(const memory_region& from, size_t offset, size_t size, std::uint64_t tag, std::uint32_t immediate, const message_type&) {
    const auto ends = parse_tag(tag);
    network.push_back({Event::data, ends.group_number, ends.target, immediate, {from.buffer + offset, from.buffer + offset + size}});
    network.push_back({Event::sent, ends.group_number, ends.target, immediate, {}});
    return true;
}
bool endpoint::post_recv(const memory_region& to, size_t offset, size_t size, std::uint64_t tag, const message_type&) {
    const auto ends = parse_tag(tag);
    posted[{ends.group_number, ends.target}].push_back({to.buffer + offset, size});
    return true;
}
bool endpoint::post_empty_send(std::uint64_t tag, std::uint32_t, const message_type&) {
    const auto ends = parse_tag(tag);
    network.push_back({Event::ready, ends.group_number, ends.target, 0, {}});
    return true;
}
bool endpoint::post_empty_recv(std::uint64_t, const message_type&) { return true; }
namespace impl {
void lf_set_error_handler(std::function<void(std::uint64_t)>) {}
}
}

static std::string text(const std::optional<schedule::block_transfer>& t) {
    return t ? std::to_string(t->target) + ":" + std::to_string(t->block_number) : "-";
}
static void schedules(unsigned members, unsigned blocks) {
    for (unsigned n = 2; n <= members; ++n) {
        std::vector<binomial_schedule> plan;
        for (unsigned i = 0; i < n; ++i) plan.emplace_back(n, i);
        for (unsigned i = 0; i < n; ++i) {
            printf("first %u %u %s", n, i, text(plan[i].get_first_block(1)).c_str());
            for (auto other : plan[i].get_connections()) printf(" %u", other);
            puts("");
        }
        for (unsigned b = 1; b <= blocks; ++b)
            for (size_t s = 0; s <= plan[0].get_total_steps(b); ++s)
                for (unsigned i = 0; i < n; ++i)
                    printf("%u %u %zu %u %s %s\n", n, b, s, i, text(plan[i].get_outgoing_transfer(b, s)).c_str(), text(plan[i].get_incoming_transfer(b, s)).c_str());
    }
}

static void run(unsigned n, unsigned messages, std::uint64_t seed) {
    network.clear(), posted.clear(), rdmc::groups.clear();
    printf("run %u %u %lu\n", n, messages, static_cast<unsigned long>(seed));
    std::vector<std::uint32_t> members(n);
    for (unsigned i = 0; i < n; ++i) members[i] = i;
    unsigned begun = 0, finished = 0;
    static const auto too_long = std::make_shared<rdma::memory_region>(65536 * block_size);
    std::vector<std::shared_ptr<rdma::memory_region>> memory(n);
    for (unsigned i = 0; i < n; ++i)
        rdmc::groups[std::uint16_t(i)] = std::make_shared<polling_group>(
            std::uint16_t(i), block_size, members, i,
            [&memory, i](size_t size) {
                memory[i] = std::make_shared<rdma::memory_region>(size);
                return rdmc::receive_destination{memory[i], 0};
            },
            [&finished, i](std::uint8_t* data, size_t size) {
                printf("deliver %u", i);
                for (size_t at = 0; at < size; at += block_size) printf(" %lu", static_cast<unsigned long>(number(data + at)));
                puts("");
                if (!i) ++finished;
            },
            std::make_unique<binomial_schedule>(n, i));
    for (std::uint64_t random = seed;;) {
        const bool idle = begun == finished && begun < messages;
        const size_t choices = network.size() + idle;
        if (!choices) break;
        random = (random * 1103515245 + 12345) % 2147483648;
        const size_t k = random / 65536 % choices;
        if (k == network.size()) {
            const size_t size = (seed + 3 * begun) % 6 + 1;
            printf("start %zu\n", size);
            auto message = std::make_shared<rdma::memory_region>(size * block_size);
            for (std::uint64_t b = 0; b < size; ++b) {
                const std::uint64_t value = 1000 * begun + b;
                std::memcpy(message->buffer + b * block_size, &value, sizeof(value));
            }
            ++begun;
            try {
                rdmc::groups[0]->send_message(too_long, 0, too_long->size);
                puts("a message with too many blocks was accepted");
            } catch (const rdmc::invalid_args&) {}
            rdmc::groups[0]->send_message(message, 0, size * block_size);
            try {
                rdmc::groups[0]->send_message(message, 0, size * block_size);
                puts("a second message was accepted");
            } catch (const rdmc::group_busy&) {}
            continue;
        }
        const Event event = network[k];
        network.erase(network.begin() + long(k));
        const auto& data_block = handlers.at(0);
        const auto& ready_for_block = handlers.at(1);
        if (event.kind == Event::ready) {
            printf("ready %u %u\n", event.from, event.to);
            ready_for_block.received(form_tag(std::uint16_t(event.to), event.from), 0, 0);
        } else if (event.kind == Event::sent) {
            printf("sent %u\n", event.from);
            data_block.sent(form_tag(std::uint16_t(event.from), event.to), event.immediate, 0);
        } else {
            const auto parts = parse_immediate(event.immediate);
            printf("data %u %u %u %u %lu\n", event.from, event.to, parts.total_blocks, parts.block_number, static_cast<unsigned long>(number(event.bytes.data())));
            auto& buffers = posted[{event.to, event.from}];
            if (buffers.empty() || buffers.front().size < event.bytes.size()) throw std::runtime_error("no buffer was posted for this block");
            std::memcpy(buffers.front().start, event.bytes.data(), event.bytes.size());
            buffers.pop_front();
            data_block.received(form_tag(std::uint16_t(event.to), event.from), event.immediate, event.bytes.size());
        }
    }
}

int main(int count, char** arg) {
    const std::string what = count > 1 ? arg[1] : "";
    if (what == "schedules" && count == 4) schedules(atoi(arg[2]), atoi(arg[3]));
    else if (what == "runs" && count == 5) {
        polling_group::initialize_message_types();
        for (unsigned n = 2; n <= unsigned(atoi(arg[2])); ++n)
            for (int seed = 1; seed <= atoi(arg[4]); ++seed) run(n, atoi(arg[3]), seed);
    } else return 2;
}