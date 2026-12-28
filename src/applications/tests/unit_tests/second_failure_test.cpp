/**
 * @file second_failure_test.cpp
 *
 * One member of the group that second_failure_test.py starts. Every member keeps
 * appending numbers to one persistent replicated object, and writes each number
 * to the file "acknowledged" once it is durable everywhere. When a file named
 * "finish" appears, the member writes the object's final state to "result".
 *
 * The script writes "<step> kill" or "<step> stop" to a file named "fault" to make
 * a member fail at a chosen step of the next view change.
 */
#include <derecho/core/derecho.hpp>

#include <chrono>
#include <csignal>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <sstream>
#include <thread>

using namespace std::chrono_literals;

extern "C" void derecho_test_point(const char* step) {
    std::ifstream file("fault");
    std::string chosen, action;
    // The rest of the line is the action, because a step can be more than one word.
    if(!std::getline(file, chosen) || !std::getline(file, action) || chosen != step) return;
    std::ofstream("fault-reached") << step << std::endl;
    raise(action == "stop" ? SIGSTOP : SIGKILL);
}

constexpr uint32_t max_members = 8;

struct State {
    uint64_t count, digest, last[max_members];
};

class Journal : public mutils::ByteRepresentable, public derecho::PersistsFields {
    persistent::Persistent<State> state;

public:
    Journal(persistent::Persistent<State>& state) : state(std::move(state)) {}
    Journal(persistent::PersistentRegistry* registry)
            : state([] { return std::make_unique<State>(State{}); }, nullptr, registry) {}

    /** The digest depends on the order of all the updates so far. */
    uint64_t append(uint32_t member, uint64_t number) {
        state->digest = (state->digest ^ (number * max_members + member)) * 1099511628211u + 1;
        state->last[member] = number;
        return ++state->count;
    }
    std::string summary() {
        std::ostringstream out;
        out << state->count << ' ' << state->digest;
        for(const uint64_t number : state->last) out << ' ' << number;
        return out.str();
    }

    REGISTER_RPC_FUNCTIONS(Journal, ORDERED_TARGETS(append, summary))
    DEFAULT_SERIALIZATION_SUPPORT(Journal, state)
};

int main(int argc, char** argv) {
    derecho::Conf::initialize(argc, argv);
    derecho::SubgroupInfo subgroups{derecho::DefaultSubgroupAllocator({{std::type_index(typeid(Journal)),
            derecho::one_subgroup_policy(derecho::flexible_even_shards(1, 1, max_members))}})};
    derecho::Group<Journal> group(subgroups, [](persistent::PersistentRegistry* registry, derecho::subgroup_id_t) {
        return std::make_unique<Journal>(registry);
    });
    const uint32_t me = group.get_my_id();
    auto& journal = group.get_subgroup<Journal>();

    std::ofstream acknowledged("acknowledged");
    for(uint64_t number = 1; !std::filesystem::exists("finish"); ++number) {
        auto results = journal.ordered_send<RPC_NAME(append)>(me, number);
        // Also read every reply. If this member got a whole window ahead of them,
        // the next ones would overwrite them.
        for(auto& reply : results.get()) {
            try {
                reply.second.get();
            } catch(derecho::rpc::node_removed_from_group_exception&) {
            }
        }
        results.await_global_persistence();
        acknowledged << number << std::endl;
    }
    // Let the others finish their last update before asking for the result.
    group.barrier_sync();
    auto results = journal.ordered_send<RPC_NAME(summary)>();
    std::ofstream("result") << results.get().get(me) << std::endl;
    group.barrier_sync();
    group.leave(true);
}