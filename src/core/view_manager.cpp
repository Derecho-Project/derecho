/**
 * @date Feb 6, 2017
 */

#include <derecho/core/detail/view_manager.hpp>

#include <derecho/core/derecho_exception.hpp>
#include <derecho/core/detail/public_key_store.hpp>
#include <derecho/core/detail/version_code.hpp>
#include <derecho/core/git_version.hpp>
#include <derecho/core/replicated.hpp>
#include <derecho/persistent/Persistent.hpp>
#include <derecho/utils/container_template_functions.hpp>
#include <derecho/utils/logger.hpp>

#include <mutils/macro_utils.hpp>

#include <arpa/inet.h>
#include <tuple>

namespace derecho {

using lock_guard_t = std::lock_guard<std::mutex>;
using unique_lock_t = std::unique_lock<std::mutex>;
using shared_lock_t = std::shared_lock<std::shared_timed_mutex>;

/* A test program can define this function to stop the process at a chosen step
 * of a view change. Otherwise it is null and is never called. */
extern "C" __attribute__((weak)) void derecho_test_point(const char* step);
static void test_point(const char* step) {
    if(derecho_test_point) derecho_test_point(step);
}

ViewManager::ViewManager(
        const SubgroupInfo& subgroup_info,
        const std::vector<std::type_index>& subgroup_type_order,
        const bool any_persistent_objects,
        std::map<subgroup_id_t, ReplicatedObject*>& object_pointer_map,
        PersistenceManager& persistence_manager,
        std::vector<view_upcall_t> _view_upcalls)
        : vm_logger(LoggerFactory::createIfAbsent(LoggerFactory::VIEWMANAGER_LOGGER_NAME, getConfString(Conf::LOGGER_VIEWMANAGER_LOG_LEVEL))),
          server_socket(getConfUInt16(Conf::DERECHO_GMS_PORT)),
          thread_shutdown(false),
          disable_partitioning_safety(getConfBoolean(Conf::DERECHO_DISABLE_PARTITIONING_SAFETY)),
          view_upcalls(_view_upcalls),
          subgroup_info(subgroup_info),
          subgroup_type_order(subgroup_type_order),
          tcp_sockets(getConfUInt32(Conf::DERECHO_LOCAL_ID), getConfUInt16(Conf::DERECHO_STATE_TRANSFER_PORT)),
          subgroup_objects(object_pointer_map),
          any_persistent_objects(any_persistent_objects),
          persistence_manager(persistence_manager) {
    tcp_sockets.set_failure_check([this](node_id_t who) { return has_failed(who); }, std::chrono::seconds(10), true);
#ifndef USE_VERBS_API
    // A dead node's connections all close at once. This one exists first.
    const auto lost = [this](uint32_t who) { return has_failed(who) || tcp_sockets.is_lost(who); };
    sst::set_failure_check(lost);
    rdma::impl::lf_set_failure_check(lost);
#endif
    rls_default_info("Derecho library running version {}.{}.{} + {} commits",
                     derecho::MAJOR_VERSION, derecho::MINOR_VERSION, derecho::PATCH_VERSION,
                     derecho::COMMITS_AHEAD_OF_VERSION);
}

ViewManager::~ViewManager() {
    thread_shutdown = true;
    // force accept to return.
    tcp::socket s{"localhost", getConfUInt16(Conf::DERECHO_GMS_PORT)};
    if(client_listener_thread.joinable()) {
        client_listener_thread.join();
    }

    old_views_cv.notify_all();
    if(old_view_cleanup_thread.joinable()) {
        old_view_cleanup_thread.join();
    }
    tcp_sockets.destroy();
}

/* ----------  0. Failures while a view is being installed ------------- */

void ViewManager::lost_during_setup(node_id_t who) {
    dbg_warn(vm_logger, "Lost node {} while installing a view", who);
    std::lock_guard<std::mutex> lock(lost_mutex);
    lost_members.insert(who);
}

bool ViewManager::has_failed(node_id_t who) {
    {
        std::lock_guard<std::mutex> lock(lost_mutex);
        if(lost_members.count(who)) return true;
    }
    // Use the old view while the new one is being set up. Its failure detector
    // runs until the new view is ready.
    if(!curr_view || !curr_view->gmsSST) return false;
    const int rank = curr_view->rank_of(who);
    const auto& suspected = curr_view->gmsSST->suspected;
    const int me = curr_view->my_rank;
    for(int row = 0; row < curr_view->num_members; ++row) {
        if(row != me && suspected[me][row]) continue;
        // If the others have given up on this node they will not answer either.
        if((rank >= 0 && suspected[row][rank]) || (suspected[row][me] && !bSilent)) return true;
    }
    return false;
}

void ViewManager::report_failure_in_view(int32_t vid, node_id_t who) {
    const int32_t installed = installed_vid;
    if(vid == installed) {
        report_failure(who);
    } else if(vid > installed) {
        lost_during_setup(who);
    }
}

bool ViewManager::suspect_lost_members() {
    installed_vid = curr_view->vid;
    std::set<node_id_t> lost;
    {
        std::lock_guard<std::mutex> lock(lost_mutex);
        lost.swap(lost_members);
    }
    bool found = false;
    DerechoSST& sst = *curr_view->gmsSST;
    for(int rank = 0; rank < curr_view->num_members; ++rank) {
        if(!curr_view->failed[rank] && !lost.count(curr_view->members[rank])) continue;
        gmssst::set(sst.suspected[curr_view->my_rank][rank], true);
        curr_view->failed[rank] = false;
        found = true;
    }
    curr_view->num_failed = 0;
    if(found) sst.put(sst.suspected);
    return found;
}

/* ----------  1. Constructor Components ------------- */
bool ViewManager::first_init() {
    if(any_persistent_objects) {
        //Attempt to load a saved View from disk, to see if one is there
        curr_view = persistent::loadObject<View>();
    }
    //The presence of a logged View on disk means this node is restarting after a crash
    if(curr_view) {
        dbg_debug(vm_logger, "Found view {} on disk", curr_view->vid);
        restart_state = std::make_unique<RestartState>();
        restart_state->restart_leader_ips = split_string(getConfString(Conf::DERECHO_RESTART_LEADERS));
        restart_state->restart_leader_ports = [&]() {
            //"Apply std::stoi over the result of split_string(getConfString(...))"
            auto port_list = split_string(getConfString(Conf::DERECHO_RESTART_LEADER_PORTS));
            std::vector<uint16_t> ports;
            for(const auto& port_str : port_list) {
                ports.emplace_back((uint16_t)std::stoi(port_str));
            }
            return ports;
        }();
        restart_state->num_leader_failures = 0;
        restart_to_initial_view();
    } else {
        startup_to_first_view();
    }
    return in_total_restart;
}

void ViewManager::startup_to_first_view() {
    const ip_addr_t my_ip = getConfString(Conf::DERECHO_LOCAL_IP);
    const uint32_t my_id = getConfUInt32(Conf::DERECHO_LOCAL_ID);
    const uint16_t my_gms_port = getConfUInt16(Conf::DERECHO_GMS_PORT);
    in_total_restart = false;
    //Determine if I am the initial leader for a new group
    if(my_ip == getConfString(Conf::DERECHO_CONTACT_IP) && my_gms_port == getConfUInt16(Conf::DERECHO_CONTACT_PORT)) {
        curr_view = std::make_unique<View>(
                0, std::vector<node_id_t>{my_id},
                std::vector<IpAndPorts>{
                        {getConfString(Conf::DERECHO_LOCAL_IP),
                         getConfUInt16(Conf::DERECHO_GMS_PORT),
                         getConfUInt16(Conf::DERECHO_STATE_TRANSFER_PORT),
                         getConfUInt16(Conf::DERECHO_SST_PORT),
                         getConfUInt16(Conf::DERECHO_RDMC_PORT),
                         getConfUInt16(Conf::DERECHO_EXTERNAL_PORT)}},
                std::vector<char>{0},
                std::vector<node_id_t>{}, std::vector<node_id_t>{},
                0, 0, subgroup_type_order);
        active_leader = true;
        await_first_view();
        setup_initial_tcp_connections(*curr_view, my_id);
    } else {
        active_leader = false;
        dbg_info(vm_logger, "Node {} starting up, sending a join request to {}", my_id, getConfString(Conf::DERECHO_CONTACT_IP));
        leader_connection = std::make_unique<tcp::socket>(getConfString(Conf::DERECHO_CONTACT_IP),
                                                          getConfUInt16(Conf::DERECHO_CONTACT_PORT));
        // Complete the initial handshake with the contact node, which may involve getting redirected to the leader
        bool success = send_join_request();
        if(!success) {
            throw derecho_exception("Connection failure when trying to send a join request to the group! Try joining again at a different node.");
        }
        // Wait for the leader to send a View, which won't happen until the new View (that includes this node) has been committed
        success = receive_view_and_leaders();
        if(!success) {
            throw derecho_exception("Leader failed while sending the initial View! Try joining again at a different node.");
        }
        dbg_debug(vm_logger, "Received initial view {} from leader: {}", curr_view->vid, curr_view->debug_string());

        setup_initial_tcp_connections(*curr_view, my_id);
    }
}

bool ViewManager::restart_to_initial_view() {
    const ip_addr_t my_ip = getConfString(Conf::DERECHO_LOCAL_IP);
    const uint32_t my_id = getConfUInt32(Conf::DERECHO_LOCAL_ID);
    const uint16_t my_gms_port = getConfUInt16(Conf::DERECHO_GMS_PORT);
    const bool enable_backup_restart_leaders = getConfBoolean(Conf::DERECHO_ENABLE_BACKUP_RESTART_LEADERS);

    // First, attempt to contact a current member to see if the system really is in total restart
    // Try the configured contact node, unless that is equal to this node
    if(!(my_ip == getConfString(Conf::DERECHO_CONTACT_IP) && my_gms_port == getConfUInt16(Conf::DERECHO_CONTACT_PORT))) {
        dbg_debug(vm_logger, "Attempting to connect to contact node {}:{} before starting in recovery mode", getConfString(Conf::DERECHO_CONTACT_IP), getConfUInt16(Conf::DERECHO_CONTACT_PORT));
        // This timeout might need to be its own config value, but for now, use 1/2 the restart leader's timeout
        bool connection_success = try_connect_to_leader(getConfString(Conf::DERECHO_CONTACT_IP),
                                                        getConfUInt16(Conf::DERECHO_CONTACT_PORT),
                                                        getConfUInt32(Conf::DERECHO_RESTART_TIMEOUT_MS) / 2);
        if(connection_success) {
            // The "contact" member responded, so this node is not the leader, and the group is probably already running
            // There is still a chance the group really is doing a restart, especially if the contact node is also the first restart leader
            active_leader = false;
            bool handshake_success = send_join_request();
            if(handshake_success) {
                bool got_initial_view = receive_view_and_leaders();
                if(got_initial_view) {
                    // If the contact member successfully sent a View, return early; this method is done
                    setup_initial_tcp_connections(*curr_view, my_id);
                    return in_total_restart;
                } else if(!in_total_restart) {
                    // If the contact member told us that the group is not doing a restart but then crashed,
                    // behave like a non-restarting node that experienced a failure while joining
                    throw derecho_exception("Leader failed while sending the initial View! Try joining again at a different node.");
                } else {
                    dbg_debug(vm_logger, "Network error while receiving View from {}:{}. Proceeding to attempt restart with restart leaders.", getConfString(Conf::DERECHO_CONTACT_IP), getConfUInt16(Conf::DERECHO_CONTACT_PORT));
                }
            } else {
                dbg_debug(vm_logger, "Network error while attempting to join at {}:{}. Proceeding to attempt restart with restart leaders.", getConfString(Conf::DERECHO_CONTACT_IP), getConfUInt16(Conf::DERECHO_CONTACT_PORT));
            }
        }
        // If try_connect timed out, proceed with the regular total restart logic
    }

    bool got_initial_view = false;
    while(!got_initial_view) {
        // A failed prepare/commit can re-enter here after the last candidate.
        if(restart_state->num_leader_failures >= restart_state->restart_leader_ips.size()
           || restart_state->num_leader_failures >= restart_state->restart_leader_ports.size())
            throw derecho_exception("No configured restart leader remains.");
        //Determine if I am the current restart leader
        if(my_ip == restart_state->restart_leader_ips[restart_state->num_leader_failures]
           && my_gms_port == restart_state->restart_leader_ports[restart_state->num_leader_failures]) {
            in_total_restart = true;
            active_leader = true;
            dbg_info(vm_logger, "Logged View {} found on disk. Restarting in recovery mode as the leader.", curr_view->vid);
            //The subgroup_type_order can't be serialized, but it's constant across restarts
            curr_view->subgroup_type_order = subgroup_type_order;
            //Set up restart state and await rejoining nodes as the leader
            restart_state->load_ragged_trim(*curr_view);
            restart_leader_state_machine = std::make_unique<RestartLeaderState>(
                    std::move(curr_view), *restart_state,
                    subgroup_info, my_id);
            await_rejoining_nodes(my_id);
            setup_initial_tcp_connections(restart_leader_state_machine->get_restart_view(), my_id);
            got_initial_view = true;
        } else {
            //If I am not a restart leader, we may or may not be in total restart;
            //in_total_restart will be set when the leader responds in send_join_request
            //Timeout heuristic: Wait for half the leader's restart timeout before concluding the leader isn't responding
            bool connection_success = try_connect_to_leader(restart_state->restart_leader_ips[restart_state->num_leader_failures],
                                                            restart_state->restart_leader_ports[restart_state->num_leader_failures],
                                                            getConfUInt32(Conf::DERECHO_RESTART_TIMEOUT_MS) / 2);
            if(connection_success) {
                active_leader = false;
                // If the initial handshake fails, leave got_initial_view false; otherwise proceed to attempt to receive the view
                if(send_join_request()) {
                    got_initial_view = receive_view_and_leaders();
                }
                if(got_initial_view) {
                    setup_initial_tcp_connections(*curr_view, my_id);
                } else {
                    if(!enable_backup_restart_leaders) {
                        throw derecho_exception("Restart leader crashed before sending the View, and backup restart leaders are disabled.");
                    }
                    assert(in_total_restart);
                    restart_state->num_leader_failures++;
                    dbg_debug(vm_logger, "Restart leader failed, moving to leader #{}", restart_state->num_leader_failures);
                }
            } else if(enable_backup_restart_leaders) {
                dbg_warn(vm_logger, "Couldn't connect to restart leader at {}:{}", restart_state->restart_leader_ips[restart_state->num_leader_failures], restart_state->restart_leader_ports[restart_state->num_leader_failures]);
                restart_state->num_leader_failures++;
                //If backup_restart_leaders is disabled, keep num_leader_failures at 0 and just keep retrying
            }
            if(!got_initial_view && restart_state->num_leader_failures >= restart_state->restart_leader_ips.size()) {
                throw derecho_exception("All configured restart leaders have failed! Giving up on restart.");
            }
        }
    }
    return in_total_restart;
}

bool ViewManager::try_connect_to_leader(const ip_addr_t& ip_address, uint16_t port, int timeout_ms) {
    using namespace std::chrono;
    // When using try_connect the socket must be default-constructed first
    leader_connection = std::make_unique<tcp::socket>();
    int connect_status = -1;
    int time_remaining_micro = timeout_ms * 1000;
    while(time_remaining_micro > 0 && connect_status != 0) {
        auto start_time = high_resolution_clock::now();
        connect_status = leader_connection->try_connect(ip_address, port, time_remaining_micro / 1000);
        auto end_time = high_resolution_clock::now();
        microseconds time_waited = duration_cast<microseconds>(end_time - start_time);
        time_remaining_micro -= time_waited.count();
    }
    return connect_status == 0;
}

bool ViewManager::send_join_request() {
    assert(leader_connection);
    const node_id_t my_id = getConfUInt32(Conf::DERECHO_LOCAL_ID);
    JoinResponse leader_response;
    bool leader_redirect;
    do {
        leader_redirect = false;
        uint64_t leader_version_hashcode;
        dbg_debug(vm_logger, "Socket connected to leader, exchanging version codes.");
        try {
            leader_connection->exchange(my_version_hashcode, leader_version_hashcode);
            if(leader_version_hashcode != my_version_hashcode) {
                throw derecho_exception("Unable to connect to Derecho group because the contact node is running on an incompatible platform or used an incompatible compiler.");
            }
            leader_connection->write(JoinRequest{my_id, false});
            leader_connection->read(leader_response);
        } catch(tcp::socket_error& e) {
            return false;
        }
        if(leader_response.code == JoinResponseCode::ID_IN_USE) {
            dbg_error(vm_logger, "Error! Leader refused connection because ID {} is already in use!", my_id);
            dbg_flush(vm_logger);
            throw derecho_exception("Leader rejected join, ID already in use.");
        }
        if(leader_response.code == JoinResponseCode::LEADER_REDIRECT) {
            //Receive the size of the IP address, then the IP address, then the port (which is a fixed size)
            std::size_t ip_addr_size;
            leader_connection->read(ip_addr_size);
            uint8_t buffer[ip_addr_size];
            leader_connection->read(buffer, ip_addr_size);
            ip_addr_t leader_ip(&buffer[0], &buffer[ip_addr_size]);
            uint16_t leader_gms_port;
            leader_connection->read(leader_gms_port);
            dbg_info(vm_logger, "That node was not the leader. Redirecting to {}:{}", leader_ip, leader_gms_port);
            //Use move-assignment to reconnect the socket to the given IP address, and try again
            leader_connection = std::make_unique<tcp::socket>(leader_ip, leader_gms_port);
            leader_redirect = true;
        }
    } while(leader_redirect);
    // Once connected to the correct leader, send this node's port information
    try {
        leader_connection->write(getConfUInt16(Conf::DERECHO_GMS_PORT));
        leader_connection->write(getConfUInt16(Conf::DERECHO_STATE_TRANSFER_PORT));
        leader_connection->write(getConfUInt16(Conf::DERECHO_SST_PORT));
        leader_connection->write(getConfUInt16(Conf::DERECHO_RDMC_PORT));
        leader_connection->write(getConfUInt16(Conf::DERECHO_EXTERNAL_PORT));
    } catch(tcp::socket_error& e) {
        return false;
    }
    // If the leader's response was TOTAL_RESTART rather than OK, this node needs to also send its logged View
    // and ragged trims as part of the rejoin request, and we should change the state variable in_total_restart
    in_total_restart = (leader_response.code == JoinResponseCode::TOTAL_RESTART);
    if(in_total_restart) {
        dbg_info(vm_logger, "Connected to leader in recovery mode.");
        if(!curr_view) {
            dbg_debug(vm_logger, "No logged View found, but leader is in recovery mode. Sending an invalid view.");
            curr_view = std::make_unique<View>(-1, std::vector<node_id_t>{}, std::vector<IpAndPorts>{},
                                               std::vector<char>{}, std::vector<node_id_t>{},
                                               std::vector<node_id_t>{}, 0, 0,
                                               std::vector<std::type_index>{});
            // Initialize restart_state, which wasn't created in first_init() because we had no logged View
            restart_state = std::make_unique<RestartState>();
            restart_state->restart_leader_ips = split_string(getConfString(Conf::DERECHO_RESTART_LEADERS));
            restart_state->restart_leader_ports = [&]() {
                auto port_list = split_string(getConfString(Conf::DERECHO_RESTART_LEADER_PORTS));
                std::vector<uint16_t> ports;
                for(const auto& port_str : port_list) {
                    ports.emplace_back((uint16_t)std::stoi(port_str));
                }
                return ports;
            }();
            restart_state->num_leader_failures = 0;
        }
        dbg_debug(vm_logger, "Sending view {} to leader", curr_view->vid);
        auto leader_socket_write = [this](const uint8_t* bytes, std::size_t size) {
            leader_connection->write(bytes, size);
        };
        try {
            leader_connection->write(mutils::bytes_size(*curr_view));
            mutils::post_object(leader_socket_write, *curr_view);
            //Restore this non-serializeable field to curr_view before using it
            curr_view->subgroup_type_order = subgroup_type_order;
            //Now that we know we need them, load ragged trims from disk
            restart_state->load_ragged_trim(*curr_view);
            dbg_debug(vm_logger, "In restart mode, sending {} ragged trims to leader", restart_state->logged_ragged_trim.size());
            /* Protocol: Send the number of RaggedTrim objects, then serialize each RaggedTrim */
            leader_connection->write(multimap_size(restart_state->logged_ragged_trim));
            for(const auto& id_to_shard_map : restart_state->logged_ragged_trim) {
                for(const auto& shard_and_trim : id_to_shard_map.second) {
                    leader_connection->write(mutils::bytes_size(*shard_and_trim.second));
                    mutils::post_object(leader_socket_write, *shard_and_trim.second);
                }
            }
        } catch(tcp::socket_error& e) {
            //If any of the leader socket operations throws an error, stop and return false
            return false;
        }
    } else {
        // If the leader responded OK, ensure restart_state is deleted even if this node was expecting a total restart
        restart_state.reset();
    }
    return true;
}

bool ViewManager::receive_view_and_leaders() {
    //This try block is to handle TCP socket errors
    try {
        //The leader will first send the size of the necessary buffer, then the serialized View
        std::size_t size_of_view;
        leader_connection->read(size_of_view);
        dbg_trace(vm_logger, "Read size_of_view = {} from leader over joiner socket", size_of_view);
        uint8_t buffer[size_of_view];
        dbg_trace(vm_logger, "Receiving initial view over joiner socket");
        leader_connection->read(buffer, size_of_view);
        curr_view = mutils::from_bytes<View>(nullptr, buffer);
        if(in_total_restart) {
            //In total restart mode, the leader will also send the RaggedTrims it has collected
            restart_state->logged_ragged_trim.clear();
            std::size_t num_of_ragged_trims;
            leader_connection->read(num_of_ragged_trims);
            dbg_debug(vm_logger, "In restart mode, receiving {} ragged trims from leader", num_of_ragged_trims);
            for(std::size_t i = 0; i < num_of_ragged_trims; ++i) {
                std::size_t size_of_ragged_trim;
                leader_connection->read(size_of_ragged_trim);
                uint8_t buffer[size_of_ragged_trim];
                leader_connection->read(buffer, size_of_ragged_trim);
                std::unique_ptr<RaggedTrim> ragged_trim = mutils::from_bytes<RaggedTrim>(nullptr, buffer);
                //operator[] is intentional: Create an empty inner map at subgroup_id if one does not exist
                restart_state->logged_ragged_trim[ragged_trim->subgroup_id].emplace(
                        ragged_trim->shard_num, std::move(ragged_trim));
            }
        }
        //Next, the leader will send the list of nodes to do state transfer from
        prior_view_shard_leaders = *receive_vector2d<int64_t>(*leader_connection);
    } catch(tcp::socket_error& e) {
        return false;
    }

    //Set up non-serialized fields of curr_view
    curr_view->subgroup_type_order = subgroup_type_order;
    curr_view->my_rank = curr_view->rank_of(getConfUInt32(Conf::DERECHO_LOCAL_ID));
    test_point("joining");
    return true;
}

void ViewManager::check_view_committed(bool& view_confirmed, bool& leader_failed) {
    assert(leader_connection);
    view_confirmed = false;
    leader_failed = false;
    CommitMessage commit_message;
    /* The leader will first sent a Prepare message, then a Commit message if the
     * new was committed at all joining members. Either one of these could be Abort
     * if the leader detected a failure.
     */
    try {
        leader_connection->read(commit_message);
        if(commit_message == CommitMessage::PREPARE) {
            dbg_debug(vm_logger, "Leader sent PREPARE");
            leader_connection->write(CommitMessage::ACK);
            //After a successful Prepare, replace commit_message with the second message,
            //which is either Commit or Abort
            leader_connection->read(commit_message);
        }
        //This checks if either the first or the second message was Abort
        if(commit_message == CommitMessage::ABORT) {
            dbg_debug(vm_logger, "Leader sent ABORT");
            const uint32_t my_id = getConfUInt32(Conf::DERECHO_LOCAL_ID);
            //Wait for a new initial view and ragged trim to be sent,
            //so that when this method returns we can try state transfer again
            leader_failed = !receive_view_and_leaders();
            if(leader_failed) throw tcp::socket_error("Leader crashed!");
            //Update the TCP connections pool for any new/failed nodes,
            //so we can run state transfer again.
            reinit_tcp_connections(*curr_view, my_id);
        }
    } catch(tcp::socket_error&) {
        leader_failed = true;
        if(restart_state && getConfBoolean(Conf::DERECHO_ENABLE_BACKUP_RESTART_LEADERS)) {
            restart_state->num_leader_failures++;
            //Throw out the curr_view the leader sent and revert to the logged one on disk
            curr_view = persistent::loadObject<View>();
        }
        return;
    }
    //Unless the final message was Commit, we need to retry state transfer
    view_confirmed = (commit_message == CommitMessage::COMMIT);
}

void ViewManager::truncate_logs() {
    assert(in_total_restart);
    for(const auto& subgroup_and_map : restart_state->logged_ragged_trim) {
        for(const auto& shard_and_trim : subgroup_and_map.second) {
            persistent::saveObject(*shard_and_trim.second,
                                   ragged_trim_filename(subgroup_and_map.first, shard_and_trim.first).c_str());
        }
    }
    dbg_debug(vm_logger, "Truncating persistent logs to conform to leader's ragged trim");

    const node_id_t my_id = getConfUInt32(Conf::DERECHO_LOCAL_ID);

    for(const auto& id_to_shard_map : restart_state->logged_ragged_trim) {
        subgroup_id_t subgroup_id = id_to_shard_map.first;
        uint32_t my_shard_id;
        //On the restart leader, the proposed view is still in RestartLeaderState
        //On all the other nodes, it's been received and stored in curr_view
        const View& restart_view = curr_view ? *curr_view : restart_leader_state_machine->get_restart_view();
        //Determine which shard, if any, this node belongs to in subgroup subgroup_id.
        //At this point, initialize_multicast_groups has not yet been called, so
        //my_subgroups has not yet been initialized in the restart view.
        bool shard_found = false;
        for(my_shard_id = 0; my_shard_id < restart_view.subgroup_shard_views.at(subgroup_id).size();
            ++my_shard_id) {
            if(restart_view.subgroup_shard_views.at(subgroup_id).at(my_shard_id).rank_of(my_id) != -1) {
                shard_found = true;
                break;
            }
        }
        if(!shard_found) {
            continue;
        }
        const auto found = id_to_shard_map.second.find(my_shard_id);
        if(found == id_to_shard_map.second.end()) continue;
        const auto& my_shard_ragged_trim = found->second;
        persistent::version_t max_delivered_version = RestartState::ragged_trim_to_latest_version(
                my_shard_ragged_trim->vid, my_shard_ragged_trim->max_received_by_sender);
        dbg_trace(vm_logger, "Truncating persistent log for subgroup {} to version {}", subgroup_id, max_delivered_version);
        dbg_flush(vm_logger);
        subgroup_objects.at(subgroup_id)->truncate(max_delivered_version);
    }
}

void ViewManager::initialize_multicast_groups(const UserMessageCallbacks& callbacks,
                                              MulticastGroupCallbacks internal_callbacks) {
    test_point("joined state");
    initialize_rdmc_sst();
    std::map<subgroup_id_t, SubgroupSettings> subgroup_settings_map;
    auto sizes = derive_subgroup_settings(*curr_view, subgroup_settings_map);
    uint32_t num_received_size = std::get<0>(sizes);
    uint32_t slot_size = std::get<1>(sizes);
    int32_t index_field_size = std::get<2>(sizes);
    dbg_trace(vm_logger, "Initial view is: {}", curr_view->debug_string());
    if(any_persistent_objects) {
        //Persist the initial View to disk as soon as possible, which is after my_subgroups has been initialized
        persistent::saveObject(*curr_view);
    }
    //Add this callback to the parameters to be passed to MulticastGroup
    internal_callbacks.post_next_version_callback =
            [this](const subgroup_id_t& subgroup_id, const persistent::version_t& ver, const uint64_t& msg_ts) {
                assert(subgroup_objects.find(subgroup_id) != subgroup_objects.end());
                subgroup_objects.at(subgroup_id)->post_next_version(ver, msg_ts);
            };
    dbg_debug(vm_logger, "Initializing SST and RDMC for the first time.");
    construct_multicast_group(callbacks, internal_callbacks, subgroup_settings_map, num_received_size, slot_size, index_field_size);
    curr_view->gmsSST->vid[curr_view->my_rank] = curr_view->vid;
}

void ViewManager::finish_setup() {
    test_point("joined sst");
    //At this point curr_view has been committed by the leader
    if(in_total_restart) {
        //If we were doing total restart, it has completed successfully
        restart_state.reset();
        in_total_restart = false;
        //The restart leader now gives up its leader role to the "real" leader
        active_leader = curr_view->i_am_leader();
    }
    //Close the initial TCP socket connection to the leader (by deleting it)
    leader_connection.reset();

    last_suspected = std::vector<bool>(curr_view->members.size());
    curr_view->gmsSST->push_row_except_slots();
    curr_view->gmsSST->sync_with_members();
    dbg_debug(vm_logger, "Done setting up initial SST and RDMC");

    if(curr_view->vid != 0 && curr_view->my_rank != curr_view->find_rank_of_leader()) {
        // If this node is joining an existing group with a non-initial view, copy the leader's num_changes, num_acked, and num_committed
        // Otherwise, you'll immediately think that there's a new proposed view change because gmsSST.num_changes[leader] > num_acked[my_rank]
        // The leader may have died since it admitted this node, before its row arrived. Then use the next
        // member's row. num_installed is the last of these counters to arrive, and is zero only after a total restart.
        int source = curr_view->find_rank_of_leader();
        for(int rank = source; rank < curr_view->num_members; ++rank) {
            if(rank != curr_view->my_rank && __atomic_load_n(&curr_view->gmsSST->num_installed[rank], __ATOMIC_ACQUIRE) > 0) {
                source = rank;
                break;
            }
        }
        curr_view->gmsSST->init_local_change_proposals(source);
        curr_view->gmsSST->push_row_except_slots();
        dbg_debug(vm_logger, "Joining node initialized its SST row from the leader");
    }

    // Handle any external-client requests that were waiting for the group to start
    for(auto& external_socket : startup_pending_external_sockets) {
        dbg_info(vm_logger, "Processing join request from external client {} at address {}", external_socket.first, external_socket.second.get_remote_ip());
        external_join_handler(external_socket.second, external_socket.first);
    }
    startup_pending_external_sockets.clear();

    create_threads();
    register_predicates();
    if(suspect_lost_members()) curr_view->wedge();

    shared_lock_t lock(view_mutex);
    for(auto& view_upcall : view_upcalls) {
        view_upcall(*curr_view);
    }
}

void ViewManager::setup_initial_tcp_connections(const View& initial_view, const node_id_t my_id) {
    {
        // A node that failed in an earlier attempt may be back.
        std::lock_guard<std::mutex> lock(lost_mutex);
        lost_members.clear();
    }
    //Establish TCP connections to each other member of the view in ascending order
    for(int i = 0; i < initial_view.num_members; ++i) {
        if(initial_view.members[i] != my_id && !initial_view.failed[i]) {
            if(tcp_sockets.add_node(initial_view.members[i],
                                    {initial_view.member_ips_and_ports[i].ip_address,
                                     initial_view.member_ips_and_ports[i].state_transfer_port})) {
                dbg_debug(vm_logger, "Established a state-transfer TCP connection to node {}", initial_view.members[i]);
            } else {
                dbg_error(vm_logger, "Failed to establish an initial TCP connection to node {}!", initial_view.members[i]);
                lost_during_setup(initial_view.members[i]);
            }
        }
    }
    test_point("joined tcp");
}

void ViewManager::reinit_tcp_connections(const View& initial_view, const node_id_t my_id) {
    {
        // A node that failed in an earlier attempt may be back.
        std::lock_guard<std::mutex> lock(lost_mutex);
        lost_members.clear();
    }
    //Delete sockets for failed members no longer in the view
    tcp_sockets.filter_to(initial_view.members);
    //Recheck the members list and establish connections to any new members
    for(int i = 0; i < initial_view.num_members; ++i) {
        if(initial_view.members[i] != my_id
           && !tcp_sockets.contains_node(initial_view.members[i])) {
            if(tcp_sockets.add_node(initial_view.members[i],
                                    {initial_view.member_ips_and_ports[i].ip_address,
                                     initial_view.member_ips_and_ports[i].state_transfer_port})) {
                dbg_debug(vm_logger, "Established a state-transfer TCP connection to node {}", initial_view.members[i]);
            } else {
                dbg_warn(vm_logger, "Failed to establish a state-transfer TCP connection to node {}", initial_view.members[i]);
            }
        }
    }
}

bool ViewManager::is_starting_leader() const {
    if(in_total_restart) {
        return active_leader;
    } else {
        return getConfString(Conf::DERECHO_LOCAL_IP) == getConfString(Conf::DERECHO_CONTACT_IP)
               && getConfUInt16(Conf::DERECHO_GMS_PORT) == getConfUInt16(Conf::DERECHO_CONTACT_PORT);
    }
}

void ViewManager::start() {
    dbg_debug(vm_logger, "Starting predicate evaluation");
    curr_view->gmsSST->start_predicate_evaluation();
}

void ViewManager::await_first_view() {
    dbg_info(vm_logger, "Startup leader waiting for an initial adequate view");
    const node_id_t my_id = getConfUInt32(Conf::DERECHO_LOCAL_ID);
    std::map<node_id_t, tcp::socket> waiting_join_sockets;
    std::set<node_id_t> members_sent_view;
    curr_view->is_adequately_provisioned = false;
    bool joiner_failed = false;
    do {
        while(!curr_view->is_adequately_provisioned) {
            tcp::socket client_socket = server_socket.accept();
            uint16_t joiner_gms_port = 0;
            uint16_t joiner_state_transfer_port = 0;
            uint16_t joiner_sst_port = 0;
            uint16_t joiner_rdmc_port = 0;
            uint16_t joiner_external_port = 0;
            node_id_t joiner_id = 0;
            try {
                uint64_t joiner_version_code;
                client_socket.exchange(my_version_hashcode, joiner_version_code);
                if(joiner_version_code != my_version_hashcode) {
                    rls_default_warn("Rejected a connection from node at {}. Node was running on an incompatible platform or used an incompatible compiler.", client_socket.get_remote_ip());
                    continue;
                }
                JoinRequest join_request;
                client_socket.read(join_request);
                if(join_request.is_external) {
                    dbg_debug(vm_logger, "Delaying an external-client request from {} until the initial view is formed", client_socket.get_remote_ip());
                    startup_pending_external_sockets.emplace_back(join_request.joiner_id, std::move(client_socket));
                    continue;
                }
                joiner_id = join_request.joiner_id;
                if(curr_view->rank_of(joiner_id) != -1) {
                    client_socket.write(JoinResponse{JoinResponseCode::ID_IN_USE, my_id});
                    continue;
                }
                client_socket.write(JoinResponse{JoinResponseCode::OK, my_id});
                client_socket.read(joiner_gms_port);
                client_socket.read(joiner_state_transfer_port);
                client_socket.read(joiner_sst_port);
                client_socket.read(joiner_rdmc_port);
                client_socket.read(joiner_external_port);
            } catch(tcp::socket_error& ex) {
                dbg_info(vm_logger, "TCP connection to {} failed during join-request handshake. Ignoring request.", client_socket.get_remote_ip());
                dbg_debug(vm_logger, "Error description: {}", ex.what());
                continue;
            }
            const ip_addr_t& joiner_ip = client_socket.get_remote_ip();
            ip_addr_t my_ip = client_socket.get_self_ip();
            //Construct a new view by appending this joiner to the previous view
            //None of these views are ever installed, so we don't use curr_view/next_view like normal
            curr_view = std::make_unique<View>(curr_view->vid,
                                               functional_append(curr_view->members, joiner_id),
                                               functional_append(curr_view->member_ips_and_ports,
                                                                 {joiner_ip, joiner_gms_port, joiner_state_transfer_port, joiner_sst_port, joiner_rdmc_port, joiner_external_port}),
                                               std::vector<char>(curr_view->num_members + 1, 0),
                                               functional_append(curr_view->joined, joiner_id),
                                               std::vector<node_id_t>{}, 0, 0,
                                               subgroup_type_order);
            make_subgroup_maps(subgroup_info, std::unique_ptr<View>(), *curr_view);
            waiting_join_sockets.emplace(joiner_id, std::move(client_socket));
            dbg_debug(vm_logger, "Node {} connected from IP address {} and GMS port {}", joiner_id, joiner_ip, joiner_gms_port);
        }
        joiner_failed = false;
        for(auto waiting_sockets_iter = waiting_join_sockets.begin();
            waiting_sockets_iter != waiting_join_sockets.end();) {
            std::size_t view_buffer_size = mutils::bytes_size(*curr_view);
            uint8_t view_buffer[view_buffer_size];
            try {
                //First send the View
                waiting_sockets_iter->second.write(view_buffer_size);
                mutils::to_bytes(*curr_view, view_buffer);
                waiting_sockets_iter->second.write(view_buffer, view_buffer_size);
                //Then send "0" as the size of the "old shard leaders" vector, since there are no old leaders
                waiting_sockets_iter->second.write(std::size_t{0});
                members_sent_view.emplace(waiting_sockets_iter->first);
                waiting_sockets_iter++;
            } catch(tcp::socket_error& e) {
                //If any socket operation failed, assume the joining node failed
                node_id_t failed_joiner_id = waiting_sockets_iter->first;
                dbg_warn(vm_logger, "Node {} failed after contacting the leader! Removing it from the initial view.", failed_joiner_id);
                //Remove the failed node and recompute the view
                std::vector<node_id_t> filtered_members(curr_view->members.size() - 1);
                std::vector<IpAndPorts> filtered_ips_and_ports(curr_view->member_ips_and_ports.size() - 1);
                std::vector<node_id_t> filtered_joiners(curr_view->joined.size() - 1);
                std::remove_copy(curr_view->members.begin(), curr_view->members.end(),
                                 filtered_members.begin(), failed_joiner_id);
                std::remove_copy(curr_view->member_ips_and_ports.begin(),
                                 curr_view->member_ips_and_ports.end(),
                                 filtered_ips_and_ports.begin(),
                                 curr_view->member_ips_and_ports[curr_view->rank_of(failed_joiner_id)]);
                std::remove_copy(curr_view->joined.begin(), curr_view->joined.end(),
                                 filtered_joiners.begin(), failed_joiner_id);
                curr_view = std::make_unique<View>(0, filtered_members, filtered_ips_and_ports,
                                                   std::vector<char>(curr_view->num_members - 1, 0), filtered_joiners,
                                                   std::vector<node_id_t>{}, 0, 0,
                                                   subgroup_type_order);
                /* This will update curr_view->is_adequately_provisioned, so set joiner_failed to true
                 * to start over from the beginning and test if we need to wait for more joiners. */
                make_subgroup_maps(subgroup_info, std::unique_ptr<View>(), *curr_view);
                waiting_join_sockets.erase(waiting_sockets_iter);
                joiner_failed = true;
                break;
            }
        }  //for (waiting_join_sockets)

        if(joiner_failed) {
            for(const node_id_t& member_sent_view : members_sent_view) {
                dbg_debug(vm_logger, "Sending view abort message to node {}", member_sent_view);
                waiting_join_sockets.at(member_sent_view).write(CommitMessage::ABORT);
            }
            members_sent_view.clear();
        }
    } while(joiner_failed);

    dbg_trace(vm_logger, "Decided on initial view: {}", curr_view->debug_string());
    //At this point, we have successfully sent an initial view to all joining nodes, so we can commit it
    //There's no state-transfer step to do, so we don't have to wait for state transfer to complete
    //before committing this view, and the Group constructor's state-transfer methods will do nothing
    for(auto waiting_sockets_iter = waiting_join_sockets.begin();
        waiting_sockets_iter != waiting_join_sockets.end();) {
        dbg_debug(vm_logger, "Sending prepare and commit messages to node {}", waiting_sockets_iter->first);
        waiting_sockets_iter->second.write(CommitMessage::PREPARE);
        waiting_sockets_iter->second.write(CommitMessage::COMMIT);
        waiting_sockets_iter = waiting_join_sockets.erase(waiting_sockets_iter);
    }
}

void ViewManager::await_rejoining_nodes(const node_id_t my_id) {
    bool quorum_achieved = false;
    while(!quorum_achieved) {
        restart_leader_state_machine->await_quorum(server_socket);
        dbg_debug(vm_logger, "Reached a quorum of nodes from view {}, created view {}", restart_leader_state_machine->get_curr_view().vid, restart_leader_state_machine->get_restart_view().vid);
        quorum_achieved = true;
        //Compute a final ragged trim
        //Actually, I don't think there's anything to "compute" because
        //we only kept the latest ragged trim from each subgroup and shard
        //So just mark all of the RaggedTrims as decided to stamp them with our approval
        for(auto& subgroup_to_map : restart_state->logged_ragged_trim) {
            for(auto& shard_trim_pair : subgroup_to_map.second) {
                shard_trim_pair.second->ballot = DerechoSST::trim_decided;
            }
        }
        whendebug(restart_leader_state_machine->print_longest_logs(););

        //Send the restart view, ragged trim, and restart shard leaders to all the members
        int64_t failed_node_id = restart_leader_state_machine->send_restart_view();
        //If a node failed while waiting for the quorum, abort this restart view and try again
        if(failed_node_id != -1) {
            dbg_warn(vm_logger, "Node {} failed while waiting for restart leader to reach a quorum!", failed_node_id);
            quorum_achieved = restart_leader_state_machine->resend_view_until_quorum_lost();
        }
    }
    dbg_debug(vm_logger, "Successfully sent restart view {} to all restarted nodes", restart_leader_state_machine->get_restart_view().vid);
    prior_view_shard_leaders = restart_state->restart_shard_leaders;
    //Now control will return to Group to do state transfer before confirming this view
}

void ViewManager::leader_prepare_initial_view(bool& view_confirmed, bool& leader_has_quorum) {
    view_confirmed = true;
    assert(restart_leader_state_machine);
    dbg_trace(vm_logger, "Sending prepare messages for restart View");
    int64_t failed_node_id = restart_leader_state_machine->send_prepare();
    if(failed_node_id != -1) {
        dbg_warn(vm_logger, "Node {} failed when sending Prepare messages for the restart view!", failed_node_id);
        restart_leader_state_machine->send_abort();
        leader_has_quorum = restart_leader_state_machine->resend_view_until_quorum_lost();
        //If there was at least one failure, we (may) need to do state transfer again, so set view to unconfirmed
        view_confirmed = false;
        return;
    }
}

void ViewManager::leader_commit_initial_view() {
    if(restart_leader_state_machine) {
        dbg_trace(vm_logger, "Decided on restart view: {}", restart_leader_state_machine->get_restart_view().debug_string());
        //Commit the restart view at all joining clients
        restart_leader_state_machine->send_commit();
        curr_view = restart_leader_state_machine->take_restart_view();
        //After sending the commit messages, it's safe to discard the restart state
        restart_leader_state_machine.reset();
    }
}

void ViewManager::initialize_rdmc_sst() {
    dbg_debug(vm_logger, "Starting global initialization of RDMC and SST, including internal TCP connection setup");
    // construct member_ips
    auto member_ips_and_rdmc_ports_map = make_member_ips_and_ports_map(*curr_view, PortType::RDMC);
    if(!rdmc::initialize(member_ips_and_rdmc_ports_map,
                         curr_view->members[curr_view->my_rank])) {
        std::cout << "Global setup failed" << std::endl;
        exit(0);
    }
    auto member_ips_and_sst_ports_map = make_member_ips_and_ports_map(*curr_view, PortType::SST);
    node_id_t my_id = curr_view->members[curr_view->my_rank];
    const std::map<node_id_t, std::pair<ip_addr_t, uint16_t>> self_ip_and_port_map = {
            {my_id,
             {getConfString(Conf::DERECHO_LOCAL_IP),
              getConfUInt16(Conf::DERECHO_EXTERNAL_PORT)}}};

#ifdef USE_VERBS_API
    sst::verbs_initialize(member_ips_and_sst_ports_map,
                          self_ip_and_port_map,
                          my_id);
#else
    sst::lf_initialize(member_ips_and_sst_ports_map,
                       self_ip_and_port_map,
                       my_id);
#endif
}

void ViewManager::create_threads() {
    client_listener_thread = std::thread{[this]() {
        pthread_setname_np(pthread_self(), "gms_listener");
        while(!thread_shutdown) {
            tcp::socket client_socket = server_socket.accept();
            dbg_debug(vm_logger, "GMS listener got a new connection from {}", client_socket.get_remote_ip());
            pending_new_sockets.locked().access.emplace_back(std::move(client_socket));
        }
    }};

    old_view_cleanup_thread = std::thread([this]() {
        pthread_setname_np(pthread_self(), "old_view");
        while(!thread_shutdown) {
            unique_lock_t old_views_lock(old_views_mutex);
            old_views_cv.wait(old_views_lock, [this]() {
                return !old_views.empty() || thread_shutdown;
            });
            if(!thread_shutdown) {
                old_views.front().reset();
                old_views.pop();
            }
        }
    });
}

void ViewManager::register_predicates() {
    /* Note that each trigger function must be wrapped in a lambda because it's
     * a member function, and lambdas are the only way to bind "this" to a member
     * function invocation. */

    auto leader_suspected_changed = [this](const DerechoSST& sst) {
        return active_leader && suspected_not_equal(sst, last_suspected);
    };
    //This trigger will actually be used by several predicates to call propose_changes
    auto propose_changes_trig = [this](DerechoSST& sst) { propose_changes(sst); };
    if(!leader_suspicion_handle.is_valid()) {
        leader_suspicion_handle = curr_view->gmsSST->predicates.insert(
                leader_suspected_changed, propose_changes_trig,
                sst::PredicateType::RECURRENT);
    }

    auto nonleader_suspected_changed = [this](const DerechoSST& sst) {
        return !active_leader && suspected_not_equal(sst, last_suspected);
    };
    auto new_suspicion_trig = [this](DerechoSST& sst) { new_suspicion(sst); };
    if(!follower_suspicion_handle.is_valid()) {
        follower_suspicion_handle = curr_view->gmsSST->predicates.insert(
                nonleader_suspected_changed, new_suspicion_trig, sst::PredicateType::RECURRENT);
    }

    auto start_join_pred = [this](const DerechoSST& sst) {
        return active_leader && has_pending_join();
    };
    if(!start_join_handle.is_valid()) {
        start_join_handle = curr_view->gmsSST->predicates.insert(
                start_join_pred, propose_changes_trig, sst::PredicateType::RECURRENT);
    }

    auto new_sockets_pred = [this](const DerechoSST& sst) {
        return has_pending_new();
    };
    auto new_sockets = [this](DerechoSST& sst) { process_new_sockets(); };
    if(!new_sockets_handle.is_valid()) {
        new_sockets_handle = curr_view->gmsSST->predicates.insert(new_sockets_pred, new_sockets,
                                                                  sst::PredicateType::RECURRENT);
    }

    auto change_commit_ready = [this](const DerechoSST& gmsSST) {
        return active_leader
               && agreed_changes(gmsSST, *curr_view) > gmsSST.num_committed[curr_view->my_rank];
    };
    auto commit_change = [this](DerechoSST& sst) { leader_commit_change(sst); };
    if(!change_commit_ready_handle.is_valid()) {
        change_commit_ready_handle = curr_view->gmsSST->predicates.insert(
                change_commit_ready, commit_change, sst::PredicateType::RECURRENT);
    }

    auto leader_proposed_change = [this](const DerechoSST& gmsSST) {
        const int leader = curr_view->find_rank_of_leader();
        const int proposed = __atomic_load_n(&gmsSST.num_changes[leader], __ATOMIC_ACQUIRE);
        // A new leader may replace changes that were never agreed, or end the
        // batch at one that was acknowledged before.
        return proposed > gmsSST.num_acked[curr_view->my_rank]
               || !same_changes(gmsSST, leader, curr_view->my_rank, proposed - gmsSST.num_installed[curr_view->my_rank]);
    };
    auto ack_proposed_change = [this](DerechoSST& sst) { acknowledge_proposed_change(sst); };
    if(!leader_proposed_handle.is_valid()) {
        leader_proposed_handle = curr_view->gmsSST->predicates.insert(
                leader_proposed_change, ack_proposed_change,
                sst::PredicateType::RECURRENT);
    }

    /* This predicate is used by non-leaders to detect when it's time to start a
     * View change. Thus, the leader must have finished committing its entire
     * batch of changes, including the end-of-view marker.
     */
    auto leader_committed_changes = [this](const DerechoSST& gmsSST) {
        // The leader may die after telling only some of us. A later leader would
        // commit the same changes, so it is enough that anyone saw the commit.
        for(int rank = 0; rank < curr_view->num_members; ++rank) {
            if(__atomic_load_n(&gmsSST.num_committed[rank], __ATOMIC_ACQUIRE)
                       > gmsSST.num_installed[curr_view->my_rank]
               && end_of_view_committed(gmsSST, rank)) {
                return true;
            }
        }
        return false;
    };
    auto view_change_trig = [this](DerechoSST& sst) { start_meta_wedge(sst); };
    if(!leader_committed_handle.is_valid()) {
        leader_committed_handle = curr_view->gmsSST->predicates.insert(
                leader_committed_changes, view_change_trig,
                sst::PredicateType::ONE_TIME);
    }

    /* This predicate detects if there are pending changes that are not yet part of a batch,
     * and I am the leader. It should run once at the beginning of each view to see if we just
     * installed a new view that already has pending changes (but not more often than that).
     */
    auto new_view_has_changes = [this](const DerechoSST& sst) {
        return active_leader
               && sst.num_changes[curr_view->my_rank] > sst.num_installed[curr_view->my_rank]
               && !changes_includes_end_of_view(sst, curr_view->my_rank);
    };
    curr_view->gmsSST->predicates.insert(new_view_has_changes,
                                         propose_changes_trig,
                                         sst::PredicateType::ONE_TIME);
}

/* ------------- 2. Predicate-Triggers That Implement View Management Logic ---------- */

void ViewManager::new_suspicion(DerechoSST& gmsSST) {
    // keep calm?
    if(bSilent) {
        return;
    }

    dbg_debug(vm_logger, "Suspected[] changed");
    const int my_rank = curr_view->my_rank;
    //Cache this before changing failed[], so we can see if the leader changed
    const int old_leader_rank = curr_view->find_rank_of_leader();

    process_suspicions(gmsSST);

    //Determine if the detected failures made me the new leader, and register the takeover predicate if so
    if(my_rank == curr_view->find_rank_of_leader() && my_rank != old_leader_rank) {
        dbg_debug(vm_logger, "The current leader failed, so this node will take over as leader");
        auto leader_change_finished = [this](const DerechoSST& sst) {
            return curr_view->i_am_leader() && previous_leaders_suspected(sst, *curr_view);
        };
        auto leader_change_trigger = [this](DerechoSST& sst) {
            new_leader_takeover(sst);
        };
        gmsSST.predicates.insert(leader_change_finished, leader_change_trigger,
                                 sst::PredicateType::ONE_TIME);
    }
}

void ViewManager::propose_changes(DerechoSST& gmsSST) {
    const int my_rank = curr_view->my_rank;
    bool done_with_joins = !has_pending_join();
    while(!done_with_joins || suspected_not_equal(gmsSST, last_suspected)) {
        // Match new_suspicion and report_failure during collective Group::leave(true).
        // A peer may publish self-suspicion before its RIP reaches this leader.
        if(bSilent) return;
        //First, check for failures
        const std::vector<int> failed_ranks = process_suspicions(gmsSST);
        for(const int failed_rank : failed_ranks) {
            //If another node reported this one as failed, don't attempt to propose changes (they will be ignored)
            if(failed_rank == my_rank) {
                if(gmsSST.rip[my_rank]) {
                    //If RIP is set, this node is shutting down, so no need to throw an exception
                    return;
                } else {
                    throw derecho_exception("Some other node reported that I failed.  Node " + std::to_string(curr_view->members[my_rank]) + " terminating.");
                }
            }
            if(!changes_contains(gmsSST, curr_view->members[failed_rank])) {
                const int next_change_index = gmsSST.num_changes[my_rank] - gmsSST.num_installed[my_rank];
                if(next_change_index == static_cast<int>(gmsSST.changes.size())) {
                    throw derecho_exception("Too many changes at once! Encountered a failure, but ran out of room in the pending changes list.");
                }

                gmssst::set(gmsSST.changes[my_rank][next_change_index],
                            make_change_proposal(curr_view->members[my_rank], curr_view->members[failed_rank]));  // Reports the failure
                gmssst::increment(gmsSST.num_changes[my_rank]);
                dbg_debug(vm_logger, "Leader proposed change #{} to remove failed node {}. Num_installed is currently {}", gmsSST.num_changes[my_rank], curr_view->members[failed_rank], gmsSST.num_installed[my_rank]);
                //Note: The proposed change has not actually been pushed yet
            }
        }

        //Second, check for joins
        while(!done_with_joins) {
            dbg_debug(vm_logger, "Leader handling a new member connection");
            if((gmsSST.num_changes[curr_view->my_rank] - gmsSST.num_committed[curr_view->my_rank])
               == static_cast<int>(curr_view->members.size())) {
                dbg_debug(vm_logger, "Delaying handling the new member, there are already {} pending changes", curr_view->members.size());
                done_with_joins = true;
                continue;
            }

            proposed_join_sockets.splice(proposed_join_sockets.end(),
                                         pending_join_sockets,
                                         pending_join_sockets.begin());

            bool success = receive_join(gmsSST, proposed_join_sockets.back().first, proposed_join_sockets.back().second);
            //If the join failed, close the socket
            if(!success) proposed_join_sockets.pop_back();

            done_with_joins = !has_pending_join();
        }
    }

    //If the next view has already been proposed, these changes will have to wait until it's installed
    if(changes_includes_end_of_view(gmsSST, my_rank)) {
        return;
    }
    //Attempt to provision the next view, and see if it will be adequate
    const int last_change_index = gmsSST.num_changes[my_rank]
                                  - gmsSST.num_installed[my_rank] - 1;
    gmssst::set(gmsSST.changes[my_rank][last_change_index].end_of_view, true);
    next_view = make_next_view(curr_view, gmsSST);
    dbg_debug(vm_logger, "Checking provisioning of view {}", next_view->vid);
    make_subgroup_maps(subgroup_info, curr_view, *next_view);
    if(!next_view->is_adequately_provisioned) {
        //Don't push the proposed changes yet; the view will stay wedged but view-change won't start
        dbg_debug(vm_logger, "Next view would not be adequately provisioned, waiting for more joins.");
        gmssst::set(gmsSST.changes[my_rank][last_change_index].end_of_view, false);
    } else {
        //Push all the proposed changes, including joiner information if any joins were proposed
        gmsSST.put(gmsSST.changes);
        if(!proposed_join_sockets.empty()) {
            gmsSST.put(gmsSST.joiner_ips.get_base() - gmsSST.getBaseAddress(),
                       gmsSST.num_changes.get_base() - gmsSST.joiner_ips.get_base());
        }
        gmsSST.put(gmsSST.num_changes);
    }
}

void ViewManager::redirect_join_attempt(tcp::socket& joiner_socket) {
    try {
        joiner_socket.write(JoinResponse{JoinResponseCode::LEADER_REDIRECT,
                                         curr_view->members[curr_view->my_rank]});
        // Send the node the IP address of the current leader
        const int rank_of_leader = curr_view->find_rank_of_leader();
        joiner_socket.write(mutils::bytes_size(
                curr_view->member_ips_and_ports[rank_of_leader].ip_address));
        auto bind_socket_write = [&joiner_socket](const uint8_t* bytes, std::size_t size) {
            joiner_socket.write(bytes, size);
        };
        mutils::post_object(bind_socket_write,
                            curr_view->member_ips_and_ports[rank_of_leader].ip_address);
        joiner_socket.write(curr_view->member_ips_and_ports[rank_of_leader].gms_port);
    } catch(tcp::socket_error& ex) {
        // Log the error, but otherwise ignore it, since we no longer care about this connection anyway
        dbg_debug(vm_logger, "TCP connection to node at {} failed while attempting to send it a leader-redirect message. Description: {}", joiner_socket.get_remote_ip(), ex.what());
    }
}

void ViewManager::process_new_sockets() {
    tcp::socket client_socket;
    {
        auto pending_new_sockets_locked = pending_new_sockets.locked();
        client_socket = std::move(pending_new_sockets_locked.access.front());
        pending_new_sockets_locked.access.pop_front();
    }
    JoinRequest join_request;
    try {
        // Exchange version codes; close the socket if the remote node has an incompatible version
        uint64_t joiner_version_code;
        client_socket.exchange(my_version_hashcode, joiner_version_code);
        if(joiner_version_code != my_version_hashcode) {
            rls_default_warn("Rejected a connection from node at {}. Node was running on an incompatible platform or used an incompatible compiler.",
                             client_socket.get_remote_ip());
            return;
        }
        client_socket.read(join_request);
    } catch(tcp::socket_error& ex) {
        dbg_warn(vm_logger, "TCP connection to {} failed before it could send a join request. Ignoring request.", client_socket.get_remote_ip());
        dbg_debug(vm_logger, "Error description: {}", ex.what());
        return;
    }
    if(join_request.is_external) {
        dbg_info(vm_logger, "Received an external join request from client {} at address {}.", join_request.joiner_id, client_socket.get_remote_ip());
        external_join_handler(client_socket, join_request.joiner_id);
    } else {
        if(active_leader) {
            pending_join_sockets.emplace_back(join_request.joiner_id, std::move(client_socket));
        } else {
            redirect_join_attempt(client_socket);
        }
    }
    return;
}
void ViewManager::external_join_handler(tcp::socket& client_socket, const node_id_t& joiner_id) {
    ExternalClientRequest request;
    try {
        if(curr_view->rank_of(joiner_id) != -1) {
            // external can't have same id as any member
            client_socket.write(JoinResponse{JoinResponseCode::ID_IN_USE, getConfUInt32(Conf::DERECHO_LOCAL_ID)});
        }
        client_socket.write(JoinResponse{JoinResponseCode::OK, getConfUInt32(Conf::DERECHO_LOCAL_ID)});
        client_socket.read(request);
    } catch(tcp::socket_error& ex) {
        dbg_warn(vm_logger, "TCP connection to external client {} failed before it could send a request. Ignoring request.", joiner_id);
        dbg_debug(vm_logger, "Socket error description: {}", ex.what());
        return;
    }
    if(request == ExternalClientRequest::GET_VIEW) {
        try {
            send_view(*curr_view, client_socket);
        } catch(tcp::socket_error& ex) {
            dbg_warn(vm_logger, "External client {} failed while attempting to send it the view.", joiner_id);
            dbg_debug(vm_logger, "Socket error description: {}", ex.what());
        }
    } else if(request == ExternalClientRequest::ESTABLISH_P2P) {
        uint16_t external_client_external_port = 0;
        try {
            client_socket.read(external_client_external_port);
        } catch(tcp::socket_error& ex) {
            dbg_warn(vm_logger, "TCP connection to external client {} failed while attempting to establish a P2P connection", joiner_id);
            dbg_debug(vm_logger, "Socket error description: {}", ex.what());
            return;
        }
        sst::add_external_node(joiner_id, {client_socket.get_remote_ip(),
                                           external_client_external_port});
        add_external_connection_upcall(joiner_id);
    } else if(request == ExternalClientRequest::REMOVE_P2P) {
        sst::remove_node(joiner_id);
        remove_external_connection_upcall(joiner_id);

        // send confirmation to client
        try {
            client_socket.write(true);
        } catch(tcp::socket_error& ex) {
            dbg_debug(vm_logger, "Socket error description: {}", ex.what());
        }
    }
}

void ViewManager::new_leader_takeover(DerechoSST& gmsSST) {
    bool prior_changes_found = copy_prior_leader_proposals(gmsSST);
    dbg_debug(vm_logger, "Taking over as the new leader; everyone suspects prior leaders.");
    const unsigned int my_rank = gmsSST.get_local_index();
    const node_id_t my_id = curr_view->members[my_rank];
    //For any changes proposed by a previous leader but after the last end-of-view,
    //re-propose them as my own changes
    if(prior_changes_found) {
        const int my_changes_length = gmsSST.num_changes[my_rank] - gmsSST.num_installed[my_rank];
        std::size_t change_index = my_changes_length - 1;
        bool end_of_view_found = gmsSST.changes[my_rank][change_index].end_of_view;
        while(!end_of_view_found) {
            gmsSST.changes[my_rank][change_index].leader_id = my_id;
            --change_index;
            end_of_view_found = gmsSST.changes[my_rank][change_index].end_of_view;
        }
    }
    bool new_changes_proposed = false;
    //For each node that I suspect, make sure a change is proposed to remove it
    for(int rank = 0; rank < curr_view->num_members; ++rank) {
        if(gmsSST.suspected[my_rank][rank]
           && !changes_contains(gmsSST, curr_view->members[rank])) {
            last_suspected[rank] = gmsSST.suspected[my_rank][rank];
            const int next_change_index = gmsSST.num_changes[my_rank] - gmsSST.num_installed[my_rank];
            if(next_change_index == (int)gmsSST.changes.size()) {
                throw derecho_exception("Ran out of room in the pending changes list!");
            }

            gmssst::set(gmsSST.changes[my_rank][next_change_index],
                        make_change_proposal(my_id, curr_view->members[rank]));
            gmssst::increment(gmsSST.num_changes[my_rank]);
            dbg_debug(vm_logger, "Leader proposed a change to remove failed node {}", curr_view->members[rank]);
            new_changes_proposed = true;
        }
    }
    if(new_changes_proposed && !prior_changes_found) {
        /* Ensure the "check for unfinished batch" predicate will run as soon as this
         * predicate is done, even if it already fired once during the current View
         * for some reason. This will take care of checking to see if the new changes
         * will make an adequate view or not. */
        auto new_view_has_changes = [this](const DerechoSST& sst) {
            return active_leader
                   && sst.num_changes[curr_view->my_rank] > sst.num_installed[curr_view->my_rank]
                   && !changes_includes_end_of_view(sst, curr_view->my_rank);
        };
        auto propose_changes_trig = [this](DerechoSST& sst) { propose_changes(sst); };
        gmsSST.predicates.insert(new_view_has_changes,
                                 propose_changes_trig,
                                 sst::PredicateType::ONE_TIME);
    }
    if(prior_changes_found) {
        //Immediately start the view-change process, since the last view proposed by the
        //old leader needs to be installed. At this point, we really hope it was adequate.
        next_view = make_next_view(curr_view, gmsSST);
        make_subgroup_maps(subgroup_info, curr_view, *next_view);
        //Push the entire new changes vector and the associated joiner_ip vectors
        gmsSST.put(gmsSST.changes);
        gmsSST.put(gmsSST.joiner_ips.get_base() - gmsSST.getBaseAddress(),
                   gmsSST.num_changes.get_base() - gmsSST.joiner_ips.get_base());
        gmsSST.put(gmsSST.num_changes);
    }
    //Allow this node to advance num_committed as the active leader
    active_leader = true;
}

void ViewManager::leader_commit_change(DerechoSST& gmsSST) {
    // Commit whole batches only. Any member may have to finish this view change,
    // so each must know where the batch ends before anyone acts on it.
    gmssst::set(gmsSST.num_committed[gmsSST.get_local_index()], agreed_changes(gmsSST, *curr_view));
    dbg_debug(vm_logger, "Leader committing change proposal #{}", gmsSST.num_committed[gmsSST.get_local_index()]);
    gmsSST.put(gmsSST.num_committed);
}

void ViewManager::acknowledge_proposed_change(DerechoSST& gmsSST) {
    const int myRank = gmsSST.get_local_index();
    const int leader = curr_view->find_rank_of_leader();
    dbg_debug(vm_logger, "Detected that leader proposed change #{}. Acknowledging.", gmsSST.num_changes[leader]);
    if(myRank != leader) {
        // Echo the count
        gmssst::set(gmsSST.num_changes[myRank], gmsSST.num_changes[leader]);

        // Echo (copy) the vector including the new changes
        gmssst::set(gmsSST.changes[myRank], gmsSST.changes[leader],
                    gmsSST.changes.size());
        // Echo the new member's IP and ports
        gmssst::set(gmsSST.joiner_ips[myRank], gmsSST.joiner_ips[leader],
                    gmsSST.joiner_ips.size());
        gmssst::set(gmsSST.joiner_gms_ports[myRank], gmsSST.joiner_gms_ports[leader],
                    gmsSST.joiner_gms_ports.size());
        gmssst::set(gmsSST.joiner_state_transfer_ports[myRank], gmsSST.joiner_state_transfer_ports[leader],
                    gmsSST.joiner_state_transfer_ports.size());
        gmssst::set(gmsSST.joiner_sst_ports[myRank], gmsSST.joiner_sst_ports[leader],
                    gmsSST.joiner_sst_ports.size());
        gmssst::set(gmsSST.joiner_rdmc_ports[myRank], gmsSST.joiner_rdmc_ports[leader],
                    gmsSST.joiner_rdmc_ports.size());
        gmssst::set(gmsSST.joiner_external_ports[myRank], gmsSST.joiner_external_ports[leader],
                    gmsSST.joiner_external_ports.size());
        gmssst::set(gmsSST.num_committed[myRank], gmsSST.num_committed[leader]);
    }

    // Acknowledge the proposed changes
    gmssst::set(gmsSST.num_acked[myRank], gmsSST.num_changes[myRank]);
    if(myRank != leader) {
        /* The leader should not push the changes information here, since it may
         * not be ready to push a batch of changes (if the next view would be
         * inadequate). Non-leaders should push the fields in order in separate
         * put() calls, to preserve ordering between dependent fields.
         */
        gmsSST.put(gmsSST.changes);
        //This pushes the contiguous set of joiner_xxx_ports fields all at once
        gmsSST.put(gmsSST.joiner_ips.get_base() - gmsSST.getBaseAddress(),
                   gmsSST.num_changes.get_base() - gmsSST.joiner_ips.get_base());
        gmsSST.put(gmsSST.num_changes);
        gmsSST.put(gmsSST.num_committed);
    }
    gmsSST.put(gmsSST.num_acked);
    dbg_debug(vm_logger, "Wedging current view.");
    curr_view->wedge();
    dbg_debug(vm_logger, "Done wedging current view.");
}

void ViewManager::start_meta_wedge(DerechoSST& gmsSST) {
    dbg_debug(vm_logger, "Meta-wedging view {} because leader num_committed is {} and local num_installed is {}", curr_view->vid, gmsSST.num_committed[curr_view->find_rank_of_leader()], gmsSST.num_installed[curr_view->my_rank]);
    // Disable all the other SST predicates, except suspected_changed and the
    // one I'm about to register
    gmsSST.predicates.remove(start_join_handle);
    gmsSST.predicates.remove(new_sockets_handle);
    gmsSST.predicates.remove(change_commit_ready_handle);
    gmsSST.predicates.remove(leader_proposed_handle);

    // Pass on the news of the commit in case its leader has died.
    for(int rank = 0; rank < curr_view->num_members; ++rank) {
        const int committed = __atomic_load_n(&gmsSST.num_committed[rank], __ATOMIC_ACQUIRE);
        if(committed > gmsSST.num_committed[curr_view->my_rank] && end_of_view_committed(gmsSST, rank)) {
            gmssst::set(gmsSST.num_committed[curr_view->my_rank], std::min(committed, static_cast<int>(gmsSST.num_changes[curr_view->my_rank])));
        }
    }
    gmsSST.put(gmsSST.num_committed);

    curr_view->wedge();
    test_point("wedged");

    /* We now need to wait for all other nodes to wedge the current view,
     * which is called "meta-wedged." To do that, this predicate trigger
     * creates a new predicate that will fire when meta-wedged is true, and
     * registers the next epoch termination method as its trigger.
     */
    auto is_meta_wedged = [this](const DerechoSST& gmsSST) {
        for(unsigned int n = 0; n < gmsSST.get_num_rows(); ++n) {
            if(!curr_view->failed[n] && !gmsSST.wedged[n]) {
                return false;
            }
        }
        return true;
    };
    auto meta_wedged_continuation = [this](DerechoSST& gmsSST) {
        terminate_epoch(gmsSST);
    };
    gmsSST.predicates.insert(is_meta_wedged, meta_wedged_continuation,
                             sst::PredicateType::ONE_TIME);
}

void ViewManager::terminate_epoch(DerechoSST& gmsSST) {
    dbg_debug(vm_logger, "MetaWedged is true; continuing epoch termination");
    test_point("terminating");

    // go through all subgroups first and acknowledge all messages received through SST
    for(const auto& shard_settings_pair :
        curr_view->multicast_group->get_subgroup_settings()) {
        const subgroup_id_t subgroup_id = shard_settings_pair.first;
        const auto& curr_subgroup_settings = shard_settings_pair.second;
        auto num_shard_members = curr_subgroup_settings.members.size();
        std::vector<int> shard_senders = curr_subgroup_settings.senders;
        auto num_shard_senders = curr_view->multicast_group->get_num_senders(shard_senders);
        std::map<uint32_t, uint32_t> shard_ranks_by_sender_rank;
        for(uint j = 0, l = 0; j < num_shard_members; ++j) {
            if(shard_senders[j]) {
                shard_ranks_by_sender_rank[l] = j;
                l++;
            }
        }
        // wait for all pending sst sends to finish
        dbg_debug(vm_logger, "Waiting for pending SST sends to finish");
        curr_view->multicast_group->sst_send_trigger(subgroup_id, curr_subgroup_settings, num_shard_members, gmsSST);
        // sst_send_trigger already posts every outstanding slot before its
        // index. Complete just the guard, never overwrite live slot storage.
        gmsSST.put_with_completion(gmsSST.index);
        gmsSST.sync_with_members(curr_view->multicast_group->get_shard_sst_indices(subgroup_id));
        while(curr_view->multicast_group->receiver_predicate(
                curr_subgroup_settings, shard_ranks_by_sender_rank,
                num_shard_senders, gmsSST)) {
            auto sst_receive_handler_lambda =
                    [this, subgroup_id, curr_subgroup_settings,
                     shard_ranks_by_sender_rank, num_shard_senders](
                            uint32_t sender_rank, volatile uint8_t* data, uint32_t size) {
                        curr_view->multicast_group->sst_receive_handler(
                                subgroup_id, curr_subgroup_settings, shard_ranks_by_sender_rank,
                                num_shard_senders, sender_rank, data, size);
                    };
            curr_view->multicast_group->receiver_function(
                    subgroup_id, curr_subgroup_settings, shard_ranks_by_sender_rank,
                    num_shard_senders, gmsSST, sst_receive_handler_lambda);
        }
    }

    gmsSST.put_with_completion(gmsSST.num_received);
    dbg_debug(vm_logger, "Doing an SST sync_with_members");
    gmsSST.sync_with_members();

    test_point("received");
    trim_handle = gmsSST.predicates.insert([](const DerechoSST&) { return true; },
                                           [this](DerechoSST& gmsSST) { agree_on_ragged_trim(gmsSST); },
                                           sst::PredicateType::RECURRENT);
}

template <typename Function>
void ViewManager::for_each_shard(const View& view, Function&& function) {
    uint32_t trim_offset = 0, num_received_offset = 0;
    for(subgroup_id_t subgroup = 0; subgroup < view.subgroup_shard_views.size(); ++subgroup) {
        uint32_t most_senders = 0;
        for(uint32_t shard = 0; shard < view.subgroup_shard_views[subgroup].size(); ++shard) {
            const SubView& members = view.subgroup_shard_views[subgroup][shard];
            const uint32_t senders = members.num_senders();
            function(subgroup, shard, members, senders, num_received_offset, trim_offset);
            trim_offset += senders;
            most_senders = std::max(most_senders, senders);
        }
        num_received_offset += most_senders;
    }
}

uint32_t ViewManager::compute_trim_size(const View& view) {
    uint32_t size = 0;
    for_each_shard(view, [&](subgroup_id_t, uint32_t, const SubView&, uint32_t senders, uint32_t, uint32_t) { size += senders; });
    return size;
}

bool ViewManager::is_majority(const DerechoSST& gmsSST, int count) const {
    if(disable_partitioning_safety) return true;
    int members = 0;
    for(int rank = 0; rank < curr_view->num_members; ++rank) members += !gmsSST.rip[rank];
    return count >= members / 2 + 1;
}

/*
 * All survivors must deliver the same messages before they leave this view, and
 * must still agree if the leader fails while it is telling them which. This is
 * Paxos, as in the TOCS paper, with the leader's rank as the ballot number:
 *
 *   1. Every member promises to ignore leaders ranked before the current one.
 *   2. Once every live member has promised, and they are a majority, the leader
 *      adopts the trim with the highest ballot that any of them has logged. If
 *      there is none it computes one from what the live members have received.
 *   3. Members log the leader's trim to disk and then echo it.
 *   4. The trim is final once every live member has echoed it and they are a
 *      majority. A restart also needs a majority, so it will find the trim.
 *
 * A member that knows the trim is final says so in its row before it moves on.
 * It then takes no further part, so this is how a later leader learns of it.
 *
 * This runs repeatedly until the trim is final. Only this thread writes the
 * promise and the ballot, and SST writes arrive in order, so a member that
 * sees a ballot also sees the trim, and one that sees an echo sees no promise
 * that the echo should have respected.
 */
void ViewManager::agree_on_ragged_trim(DerechoSST& gmsSST) {
    const int me = curr_view->my_rank;
    const int members = curr_view->num_members;
    const auto promise_of = [&](int rank) { return __atomic_load_n(&gmsSST.trim_promise[rank], __ATOMIC_ACQUIRE); };
    const auto ballot_of = [&](int rank) { return __atomic_load_n(&gmsSST.trim_ballot[rank], __ATOMIC_ACQUIRE); };
    const auto copy_from = [&](int rank) {
        gmssst::set(gmsSST.global_min[me], gmsSST.global_min[rank], gmsSST.global_min.size());
        gmssst::set(gmsSST.trim_failed[me], gmsSST.trim_failed[rank], gmsSST.trim_failed.size());
    };
    const auto publish = [&](int32_t ballot) {
        if(any_persistent_objects) log_ragged_trim(ballot);
        gmsSST.put(gmsSST.global_min);
        gmsSST.put(gmsSST.trim_failed);
        __atomic_store_n(&gmsSST.trim_ballot[me], ballot, __ATOMIC_RELEASE);
        // Writes are sent from this row. Do not change it for a later ballot
        // until everyone has these values.
        gmsSST.put_with_completion(gmsSST.trim_ballot);
    };
    const auto finish = [&] {
        gmsSST.predicates.remove(trim_handle);
        if(gmsSST.trim_failed[me][me]) {
            // The others decided without this node, so it may lack some of the messages.
            throw derecho_exception("Some other node reported that I failed.  Node " + std::to_string(curr_view->members[me]) + " terminating.");
        }
        test_point("decided");
        deliver_ragged_trim(gmsSST);
    };

    for(int rank = 0; rank < members; ++rank) {
        if(ballot_of(rank) == DerechoSST::trim_decided) {
            copy_from(rank);
            publish(DerechoSST::trim_decided);
            return finish();
        }
    }

    const int leader = curr_view->find_rank_of_leader();
    const int32_t ballot = leader + 1;
    if(promise_of(me) < ballot) {
        __atomic_store_n(&gmsSST.trim_promise[me], ballot, __ATOMIC_RELEASE);
        gmsSST.put(gmsSST.trim_promise);
    }

    if(ballot_of(me) != ballot) {
        if(leader == me) {
            int promised = 0, newest = -1;
            for(int rank = 0; rank < members; ++rank) {
                if(!curr_view->failed[rank]) {
                    if(promise_of(rank) < ballot) return;
                    ++promised;
                }
                if(ballot_of(rank) > (newest < 0 ? 0 : ballot_of(newest))) newest = rank;
            }
            if(!is_majority(gmsSST, promised)) return;
            test_point("promised");
            if(newest >= 0) {
                dbg_debug(vm_logger, "Adopting the ragged trim that member {} logged under ballot {}", newest, ballot_of(newest));
                copy_from(newest);
                // Its row can change only after it has promised to follow another
                // leader. What we copied may then be a mixture, but we are deposed.
                if(promise_of(newest) > ballot) return;
            } else {
                for_each_shard(*curr_view, [&](subgroup_id_t, uint32_t, const SubView& shard, uint32_t senders,
                                               uint32_t received, uint32_t trim) {
                    for(uint32_t sender = 0; sender < senders; ++sender) {
                        int least = no_trim;
                        for(const node_id_t member : shard.members) {
                            const int rank = curr_view->rank_of(member);
                            if(curr_view->failed[rank]) continue;
                            const int count = __atomic_load_n(&gmsSST.num_received[rank][received + sender], __ATOMIC_ACQUIRE);
                            least = least == no_trim ? count : std::min(least, count);
                        }
                        gmssst::set(gmsSST.global_min[me][trim + sender], least);
                    }
                });
                for(int rank = 0; rank < members; ++rank) {
                    gmssst::set(gmsSST.trim_failed[me][rank], static_cast<bool>(curr_view->failed[rank]));
                }
            }
            test_point("proposing");
            publish(ballot);
            test_point("proposed");
        } else {
            if(ballot_of(leader) != ballot) return;
            copy_from(leader);
            test_point("logging");
            publish(ballot);
            test_point("echoed");
        }
    }

    int echoed = 0;
    for(int rank = 0; rank < members; ++rank) {
        if(ballot_of(rank) == ballot) {
            ++echoed;
        } else if(!curr_view->failed[rank]) {
            return;
        }
    }
    if(!is_majority(gmsSST, echoed)) return;
    __atomic_store_n(&gmsSST.trim_ballot[me], DerechoSST::trim_decided, __ATOMIC_RELEASE);
    gmsSST.put(gmsSST.trim_ballot);
    finish();
}

void ViewManager::deliver_ragged_trim(DerechoSST& gmsSST) {
    dbg_debug(vm_logger, "The ragged trim is final");
    for_each_shard(*curr_view, [&](subgroup_id_t subgroup, uint32_t shard, const SubView&, uint32_t senders, uint32_t, uint32_t trim) {
        const auto mine = curr_view->my_subgroups.find(subgroup);
        if(!senders || mine == curr_view->my_subgroups.end() || mine->second != shard) return;
        std::vector<int32_t> last(senders);
        for(uint32_t sender = 0; sender < senders; ++sender) last[sender] = gmsSST.global_min[curr_view->my_rank][trim + sender];
        curr_view->multicast_group->deliver_messages_upto(last, subgroup, senders);
    });
    test_point("delivered");

    // Wait for persistence to finish for messages delivered in RaggedEdgeCleanup before continuing
    auto persistence_finished_pred = [this](const DerechoSST& gmsSST) {
        // For each subgroup/shard that this node is a member of...
        for(const auto& subgroup_shard_pair : curr_view->my_subgroups) {
            const subgroup_id_t subgroup_id = subgroup_shard_pair.first;
            const uint32_t shard_num = subgroup_shard_pair.second;
            if(curr_view->subgroup_shard_views.at(subgroup_id).at(shard_num).mode == Mode::UNORDERED) {
                // Skip non-ordered subgroups, they never do persistence
                continue;
            }
            // Null messages can follow it, and those are never persisted.
            const message_id_t last_delivered_seq_num = curr_view->multicast_group->get_last_versioned_message(subgroup_id);
            // For each member of that shard...
            for(const node_id_t& shard_member :
                curr_view->subgroup_shard_views.at(subgroup_id).at(shard_num).members) {
                uint member_row = curr_view->rank_of(shard_member);
                // Check to see if the member persisted up to the ragged edge trim
                if(!curr_view->failed[member_row]
                   && persistent::unpack_version<int32_t>(
                              __atomic_load_n(&gmsSST.persisted_num[member_row][subgroup_id], __ATOMIC_ACQUIRE))
                                      .second
                              < last_delivered_seq_num) {
                    dbg_trace(vm_logger, "Waiting for node {} to finish persisting update {}", shard_member, last_delivered_seq_num);
                    return false;
                }
            }
        }
        return true;
    };

    auto finish_view_change_trig = [this](DerechoSST& gmsSST) {
        finish_view_change(gmsSST);
    };

    gmsSST.predicates.insert(persistence_finished_pred, finish_view_change_trig,
                             sst::PredicateType::ONE_TIME);
}

void ViewManager::finish_view_change(DerechoSST& gmsSST) {
    dbg_debug(vm_logger, "Ragged trim messages are persisted, finishing view change");
    std::unique_lock<std::shared_timed_mutex> write_lock(view_mutex);

    // Disable all the other SST predicates, except suspected_changed
    gmsSST.predicates.remove(start_join_handle);
    gmsSST.predicates.remove(new_sockets_handle);
    gmsSST.predicates.remove(change_commit_ready_handle);
    gmsSST.predicates.remove(leader_proposed_handle);

    const node_id_t my_id = curr_view->members[curr_view->my_rank];
    const bool was_leader = active_leader;
    test_point("finishing");

    curr_view->multicast_group->finish_persistence(curr_view->failed);

    // Every survivor has the same committed changes and the same trim, which
    // names the failures to allow for. So each works out the next view alone and
    // there is no leader to lose at this point.
    curr_view->num_failed = 0;
    for(int rank = 0; rank < curr_view->num_members; ++rank) {
        curr_view->failed[rank] = gmsSST.trim_failed[curr_view->my_rank][rank];
        curr_view->num_failed += curr_view->failed[rank];
    }
    if(curr_view->failed[curr_view->my_rank]) {
        throw derecho_exception("Some other node reported that I failed.  Node " + std::to_string(my_id) + " terminating.");
    }
    next_view = make_next_view(curr_view, gmsSST);
    for(int rank = 0; rank < next_view->num_members; ++rank) {
        const int old_rank = curr_view->rank_of(next_view->members[rank]);
        const bool failed = old_rank >= 0 && curr_view->failed[old_rank];
        next_view->num_failed += failed - next_view->failed[rank];
        next_view->failed[rank] = failed;
    }
    make_subgroup_maps(subgroup_info, curr_view, *next_view);

    std::map<subgroup_id_t, SubgroupSettings> next_subgroup_settings;
    auto sizes = derive_subgroup_settings(*next_view, next_subgroup_settings);
    uint32_t new_num_received_size = std::get<0>(sizes);
    uint32_t new_slot_size = std::get<1>(sizes);
    uint32_t new_index_field_size = std::get<2>(sizes);

    dbg_debug(vm_logger, "Ready to transition to the next View: {}", next_view->debug_string());
    // Determine the shard leaders in the old view and re-index them by new subgroup IDs
    vector_int64_2d old_shard_leaders_by_id = old_shard_leaders_by_new_ids(
            *curr_view, *next_view);

    // Only the leader that a joining node contacted can send it the view. If that
    // leader has died the joining node gives up, and the next view removes it.
    std::map<node_id_t, tcp::socket> joiner_sockets;
    for(const node_id_t joiner : next_view->joined) {
        const auto found = std::find_if(proposed_join_sockets.begin(), proposed_join_sockets.end(),
                                        [&](const auto& entry) { return entry.first == joiner; });
        if(found == proposed_join_sockets.end()) continue;
        tcp::socket& joiner_socket = joiner_sockets.emplace(joiner, std::move(found->second)).first->second;
        proposed_join_sockets.erase(found);
        try {
            dbg_debug(vm_logger, "Sending joining node {} the new view and the old shard leaders", joiner);
            send_view(*next_view, joiner_socket);
            joiner_socket.write(mutils::bytes_size(old_shard_leaders_by_id));
            mutils::post_object([&](const uint8_t* bytes, std::size_t size) { joiner_socket.write(bytes, size); },
                                old_shard_leaders_by_id);
        } catch(tcp::socket_error&) {
            lost_during_setup(joiner);
        }
        test_point("sent view");
    }

    // Set up TCP connections to the joined nodes
    update_tcp_connections();
    test_point("connected");
    // If every survivor of a shard has moved out of it, its old leader must send
    // the state before the next step destroys it.
    transfer_state(*next_view, old_shard_leaders_by_id, {}, false, true);

    // Re-initialize this node's RPC objects. This calls transfer_state to receive
    // the state of any new ones, and to send that of the rest to new members.
    dbg_debug(vm_logger, "Receiving state for local Replicated Objects");
    initialize_subgroup_objects(my_id, *next_view, old_shard_leaders_by_id);

    // Once state transfer completes, we can tell joining clients to commit the view
    for(const CommitMessage message : {CommitMessage::PREPARE, CommitMessage::COMMIT}) {
        for(auto& joiner : joiner_sockets) {
            try {
                joiner.second.write(message);
            } catch(tcp::socket_error&) {
                lost_during_setup(joiner.first);
            }
        }
    }
    joiner_sockets.clear();
    test_point("transferred");

    // Delete the last three GMS predicates from the old SST in preparation for deleting it
    gmsSST.predicates.remove(leader_committed_handle);
    gmsSST.predicates.remove(leader_suspicion_handle);
    gmsSST.predicates.remove(follower_suspicion_handle);

    dbg_debug(vm_logger, "Starting creation of new SST and DerechoGroup for view {}", next_view->vid);
    for(const node_id_t failed_node_id : next_view->departed) {
        dbg_debug(vm_logger, "Removing global TCP connections for failed node {} from RDMC and SST", failed_node_id);
#ifdef USE_VERBS_API
        rdma::impl::verbs_remove_connection(failed_node_id);
#else
        rdma::impl::lf_remove_connection(failed_node_id);
#endif
        sst::remove_node(failed_node_id);
    }
    // if new members have joined, tell RDMC and SST to add socket connections to them
    for(const bool rdmc : {true, false}) {
        for(const node_id_t joiner : next_view->joined) {
            const IpAndPorts& address = next_view->member_ips_and_ports[next_view->rank_of(joiner)];
            const std::pair<ip_addr_t, uint16_t> endpoint(address.ip_address, rdmc ? address.rdmc_port : address.sst_port);
#ifdef USE_VERBS_API
            const bool added = rdmc ? rdma::impl::verbs_add_connection(joiner, endpoint) : sst::add_node(joiner, endpoint);
#else
            const bool added = rdmc ? rdma::impl::lf_add_connection(joiner, endpoint) : sst::add_node(joiner, endpoint);
#endif
            if(!added) lost_during_setup(joiner);
        }
    }

    // This will block until everyone responds to SST/RDMC initial handshakes
    transition_multicast_group(next_subgroup_settings, new_num_received_size, new_slot_size, new_index_field_size);
    dbg_debug(vm_logger, "Done setting up SST and MulticastGroup for view {}; about to do a sync_with_members()", next_view->vid);

    test_point("rebuilt");
    // New members can now proceed to view_manager.finish_setup(), which will call put() and sync()
    next_view->gmsSST->push_row_except_slots();
    next_view->gmsSST->sync_with_members();
    // Until now the old group's heartbeat has shown the others that we are alive.
    curr_view->multicast_group.reset();
    {
        lock_guard_t old_views_lock(old_views_mutex);
        old_views.push(std::move(curr_view));
        old_views_cv.notify_all();
    }
    curr_view = std::move(next_view);

    if(any_persistent_objects) {
        // Write the new view to disk before using it
        persistent::saveObject(*curr_view);
    }

    // Re-initialize last_suspected (suspected[] has been reset to all false in the new view)
    last_suspected.assign(curr_view->members.size(), false);

    // Register predicates in the new view
    active_leader = was_leader && curr_view->my_rank == 0;
    register_predicates();
    if(!active_leader && curr_view->my_rank == 0) {
        // The leader that proposed this view has died. It may have told others
        // about changes that we have not seen.
        curr_view->gmsSST->predicates.insert([](const DerechoSST&) { return true; },
                                             [this](DerechoSST& sst) { new_leader_takeover(sst); },
                                             sst::PredicateType::ONE_TIME);
    }

    // If members have already failed we need another view change at once. Report
    // them as new suspicions, which also chooses a new leader if one is needed.
    // Don't let any multicasts start.
    if(suspect_lost_members()) curr_view->wedge();

    dbg_debug(vm_logger, "Delivering new-view upcalls for view {}", curr_view->vid);
    // Announce the new view to the application
    for(auto& view_upcall : view_upcalls) {
        view_upcall(*curr_view);
    }

    curr_view->gmsSST->start_predicate_evaluation();
    view_change_cv.notify_all();
    test_point("installed");
    dbg_debug(vm_logger, "Done with view change to view {}", curr_view->vid);
}

/* ------------- 3. Helper Functions for Predicates and Triggers ------------- */

void ViewManager::construct_multicast_group(const UserMessageCallbacks& callbacks,
                                            const MulticastGroupCallbacks& internal_callbacks,
                                            const std::map<subgroup_id_t, SubgroupSettings>& subgroup_settings,
                                            const uint32_t num_received_size,
                                            const uint32_t slot_size,
                                            const uint32_t index_field_size) {
    const auto num_subgroups = curr_view->subgroup_shard_views.size();
    const std::size_t signature_size = persistence_manager.get_signature_size();

    curr_view->gmsSST = std::make_shared<DerechoSST>(
            sst::SSTParams(
                    curr_view->members, curr_view->members[curr_view->my_rank],
                    [this, vid = curr_view->vid](const uint32_t node_id) { report_failure_in_view(vid, node_id); },
                    curr_view->failed, false),
            num_subgroups, signature_size, num_received_size, compute_trim_size(*curr_view), slot_size, index_field_size);

    curr_view->multicast_group = std::make_unique<MulticastGroup>(
            curr_view->members, curr_view->members[curr_view->my_rank],
            curr_view->gmsSST, callbacks, internal_callbacks, num_subgroups, subgroup_settings,
            getConfUInt32(Conf::DERECHO_HEARTBEAT_MS),
            persistence_manager, curr_view->failed);
}

void ViewManager::transition_multicast_group(
        const std::map<subgroup_id_t, SubgroupSettings>& new_subgroup_settings,
        const uint32_t new_num_received_size, const uint32_t new_slot_size, const uint32_t new_index_field_size) {
    const auto num_subgroups = next_view->subgroup_shard_views.size();
    const std::size_t signature_size = persistence_manager.get_signature_size();

    next_view->gmsSST = std::make_shared<DerechoSST>(
            sst::SSTParams(
                    next_view->members, next_view->members[next_view->my_rank],
                    [this, vid = next_view->vid](const uint32_t node_id) { report_failure_in_view(vid, node_id); },
                    next_view->failed, false),
            num_subgroups, signature_size, new_num_received_size, compute_trim_size(*next_view), new_slot_size, new_index_field_size);

    next_view->multicast_group = std::make_unique<MulticastGroup>(
            next_view->members, next_view->members[next_view->my_rank],
            next_view->gmsSST, std::move(*curr_view->multicast_group), num_subgroups,
            new_subgroup_settings,
            next_view->failed);

    // Initialize this node's row in the new SST
    int changes_installed = next_view->joined.size() + next_view->departed.size();
    dbg_debug(vm_logger, "Initializing local SST row for view {}, with {} changes installed", next_view->vid, changes_installed);
    next_view->gmsSST->init_local_row_from_previous(
            (*curr_view->gmsSST), curr_view->my_rank, changes_installed);
    gmssst::set(next_view->gmsSST->vid[next_view->my_rank], next_view->vid);
}

bool ViewManager::receive_join(DerechoSST& gmsSST, const node_id_t joiner_id, tcp::socket& joiner_socket) {
    struct in_addr joiner_ip_packed;
    inet_aton(joiner_socket.get_remote_ip().c_str(), &joiner_ip_packed);

    const node_id_t my_id = curr_view->members[curr_view->my_rank];
    uint16_t joiner_gms_port = 0;
    uint16_t joiner_state_transfer_port = 0;
    uint16_t joiner_sst_port = 0;
    uint16_t joiner_rdmc_port = 0;
    uint16_t joiner_external_port = 0;
    try {
        if(curr_view->rank_of(joiner_id) != -1) {
            dbg_warn(vm_logger, "Joining node at IP {} announced it has ID {}, which is already in the View!", joiner_socket.get_remote_ip(), joiner_id);
            joiner_socket.write(JoinResponse{JoinResponseCode::ID_IN_USE, my_id});
            return false;
        }
        joiner_socket.write(JoinResponse{JoinResponseCode::OK, my_id});

        joiner_socket.read(joiner_gms_port);
        joiner_socket.read(joiner_state_transfer_port);
        joiner_socket.read(joiner_sst_port);
        joiner_socket.read(joiner_rdmc_port);
        joiner_socket.read(joiner_external_port);
    } catch(tcp::socket_error& ex) {
        dbg_warn(vm_logger, "TCP connection to node {} at IP {} failed during join-request handshake. Ignoring request.", joiner_id, joiner_socket.get_remote_ip());
        dbg_debug(vm_logger, "Socket error description: {}", ex.what());
        return false;
    }

    dbg_debug(vm_logger, "Proposing change #{} to add node {}. Num_installed is currently {}", gmsSST.num_changes[curr_view->my_rank] + 1, joiner_id, gmsSST.num_installed[curr_view->my_rank]);
    size_t next_change_index = gmsSST.num_changes[curr_view->my_rank]
                               - gmsSST.num_installed[curr_view->my_rank];
    if(next_change_index == gmsSST.changes.size()) {
        // This shouldn't happen because leader_start_join already checked that
        // num_changes - num_committed < members.size(), but we should check
        // anyway in case num_committed is much larger than num_installed
        throw derecho_exception("Too many changes at once! Processing a join, but ran out of room in the pending changes list.");
    }
    gmssst::set(gmsSST.changes[curr_view->my_rank][next_change_index],
                make_change_proposal(my_id, joiner_id));
    gmssst::set(gmsSST.joiner_ips[curr_view->my_rank][next_change_index],
                joiner_ip_packed.s_addr);
    gmssst::set(gmsSST.joiner_gms_ports[curr_view->my_rank][next_change_index],
                joiner_gms_port);
    gmssst::set(gmsSST.joiner_state_transfer_ports[curr_view->my_rank][next_change_index],
                joiner_state_transfer_port);
    gmssst::set(gmsSST.joiner_sst_ports[curr_view->my_rank][next_change_index],
                joiner_sst_port);
    gmssst::set(gmsSST.joiner_rdmc_ports[curr_view->my_rank][next_change_index],
                joiner_rdmc_port);
    gmssst::set(gmsSST.joiner_external_ports[curr_view->my_rank][next_change_index],
                joiner_external_port);

    gmssst::increment(gmsSST.num_changes[curr_view->my_rank]);
    //Don't actually push the proposed join yet, because we don't know if it's the last change in the batch

    if(!curr_view->is_wedged()) {
        dbg_debug(vm_logger, "Wedging view {}", curr_view->vid);
        curr_view->wedge();
    }
    return true;
}

std::vector<int> ViewManager::process_suspicions(DerechoSST& gmsSST) {
    std::vector<int> failed_ranks;
    const int my_rank = curr_view->my_rank;
    int num_departed = 0;
    // Aggregate suspicions into gmsSST[myRank].Suspected;
    for(int r = 0; r < curr_view->num_members; r++) {
        // A member that was only paused may suspect everyone when it wakes up.
        for(int who = 0; who < curr_view->num_members && !curr_view->failed[r]; who++) {
            gmssst::set(gmsSST.suspected[my_rank][who],
                        gmsSST.suspected[my_rank][who] || gmsSST.suspected[r][who]);
        }
        if(gmsSST.rip[r]) {
            num_departed++;
        }
    }

    for(int curr_rank = 0; curr_rank < curr_view->num_members; curr_rank++) {
        //Check if the node at curr_rank is newly suspected
        if(gmsSST.suspected[my_rank][curr_rank] && !last_suspected[curr_rank]) {
            // This is safer than copy_suspected, since suspected[] might change during this loop
            last_suspected[curr_rank] = gmsSST.suspected[my_rank][curr_rank];
            dbg_debug(vm_logger, "Marking {} failed", curr_view->members[curr_rank]);
            failed_ranks.emplace_back(curr_rank);

            if(!gmsSST.rip[my_rank] && curr_view->num_failed != 0
               && (curr_view->num_failed - num_departed >= (curr_view->num_members - num_departed + 1) / 2)) {
                if(disable_partitioning_safety) {
                    dbg_warn(vm_logger, "Potential partitioning event, but partitioning safety is disabled. num_failed - num_departed = {} but num_members - num_departed + 1 = {}",
                             curr_view->num_failed - num_departed, curr_view->num_members - num_departed + 1);
                } else {
                    throw derecho_partitioning_exception(curr_view->num_failed - num_departed, curr_view->num_members - num_departed + 1);
                }
            }

            dbg_debug(vm_logger, "GMS telling SST to freeze row {}", curr_rank);
            gmsSST.freeze(curr_rank);
            //These two lines are the same as Vc.wedge()
            curr_view->multicast_group->wedge();
            gmssst::set(gmsSST.wedged[my_rank], true);
            //Synchronize Vc.failed with gmsSST.suspected
            if(!curr_view->failed[curr_rank]) curr_view->num_failed++;
            curr_view->failed[curr_rank] = true;

            if(!gmsSST.rip[my_rank] && curr_view->num_failed != 0
               && (curr_view->num_failed - num_departed >= (curr_view->num_members - num_departed + 1) / 2)) {
                if(disable_partitioning_safety) {
                    dbg_warn(vm_logger, "Potential partitioning event, but partitioning safety is disabled. num_failed - num_left = {} but num_members - num_departed + 1 = {}",
                             curr_view->num_failed - num_departed, curr_view->num_members - num_departed + 1);
                } else {
                    throw derecho_partitioning_exception(curr_view->num_failed - num_departed, curr_view->num_members - num_departed + 1);
                }
            }

            // push change to gmsSST.suspected[myRank]
            gmsSST.put(gmsSST.suspected);
            // push change to gmsSST.wedged[myRank]
            gmsSST.put(gmsSST.wedged);
        }
    }
    return failed_ranks;
}

void ViewManager::send_view(const View& new_view, tcp::socket& client_socket) {
    auto bind_socket_write = [&client_socket](const uint8_t* bytes, std::size_t size) {
        client_socket.write(bytes, size);
    };
    std::size_t size_of_view = mutils::bytes_size(new_view);
    dbg_trace(vm_logger, "Sending node at {} the new view. View size is {} bytes", client_socket.get_remote_ip(), size_of_view);
    client_socket.write(size_of_view);
    dbg_trace(vm_logger, "send_view starting to send view");
    mutils::post_object(bind_socket_write, new_view);
}

std::vector<node_id_t> ViewManager::get_state_donors(const View& view, subgroup_id_t subgroup_id, uint32_t shard,
                                                     int64_t leader, bool total_restart) {
    if(leader < 0) return {};
    // After a total restart only the chosen leader is sure to have the whole log.
    if(total_restart) return {static_cast<node_id_t>(leader)};
    std::vector<node_id_t> donors;
    const SubView& members = view.subgroup_shard_views.at(subgroup_id).at(shard);
    for(const node_id_t member : members.members) {
        const bool joined = std::find(members.joined.begin(), members.joined.end(), member) != members.joined.end();
        if(!joined && !view.failed[view.rank_of(member)]) donors.push_back(member);
    }
    if(donors.empty()) donors.push_back(leader);
    return donors;
}

/*
 * A member that needs the state of a shard asks one donor at a time, and tells
 * all of them once it has it. Each node answers and asks at the same time, and
 * takes messages from anyone in any order, because nodes can depend on each
 * other in both directions. Writes go through one thread per peer, so that this
 * thread never stops reading.
 */
void ViewManager::transfer_state(const View& view, const vector_int64_2d& old_shard_leaders,
                                 const std::set<std::pair<subgroup_id_t, node_id_t>>& wanted,
                                 bool total_restart, bool departing) {
    enum Kind : uint32_t { request, object, received };
    using Frame = StateTransferFrame;
    const node_id_t my_id = getConfUInt32(Conf::DERECHO_LOCAL_ID);
    // Members that still have to say that they have the state this node holds
    std::set<std::pair<node_id_t, subgroup_id_t>> unanswered;
    // The donors of each subgroup that this node still needs, starting with the one it has asked
    std::map<subgroup_id_t, std::pair<std::vector<node_id_t>, std::size_t>> missing;
    for(subgroup_id_t subgroup = 0; subgroup < old_shard_leaders.size(); ++subgroup) {
        const bool is_wanted = std::any_of(wanted.begin(), wanted.end(), [&](const auto& entry) { return entry.first == subgroup; });
        for(uint32_t shard = 0; shard < old_shard_leaders[subgroup].size(); ++shard) {
            const auto donors = get_state_donors(view, subgroup, shard, old_shard_leaders[subgroup][shard], total_restart);
            const SubView& members = view.subgroup_shard_views.at(subgroup).at(shard);
            const bool member = members.rank_of(my_id) != -1;
            if(std::find(donors.begin(), donors.end(), my_id) != donors.end() && (total_restart || departing == !member)) {
                for(const node_id_t peer : total_restart ? members.members : members.joined) {
                    if(peer != my_id && tcp_sockets.contains_node(peer)) unanswered.emplace(peer, subgroup);
                }
            }
            if(is_wanted && member) missing[subgroup] = {donors, 0};
        }
    }

    std::map<node_id_t, std::future<void>> writing;
    const auto write_to = [&](node_id_t peer, std::function<void(tcp::socket&)> action) {
        tcp::socket* socket = tcp_sockets.find_socket(peer);
        if(!socket) return;
        std::future<void> previous = std::move(writing[peer]);
        writing[peer] = std::async(std::launch::async, [socket, action, previous = std::move(previous)]() mutable {
            if(previous.valid()) previous.wait();
            try {
                action(*socket);
            } catch(tcp::socket_error&) {
                // The reading side finds out too.
            }
        });
    };
    const auto ask = [&](subgroup_id_t subgroup) {
        auto& [donors, next] = missing.at(subgroup);
        while(next < donors.size() && !tcp_sockets.contains_node(donors[next])) ++next;
        if(next == donors.size()) {
            throw derecho_exception("Fatal error: every node with the state of subgroup " + std::to_string(subgroup) + " failed during state transfer!");
        }
        ReplicatedObject* state = subgroup_objects.at(subgroup);
        const int64_t log_tail = state->is_persistent() ? state->get_minimum_latest_persisted_version() : persistent::INVALID_VERSION;
        dbg_debug(vm_logger, "Asking node {} for the state of subgroup {} after version {}", donors[next], subgroup, log_tail);
        write_to(donors[next], [=](tcp::socket& socket) { socket.write(Frame{request, subgroup, log_tail}); });
    };
    // Returns false for a message that belongs to the other phase of this view change
    const auto handle = [&](node_id_t peer, const Frame& frame) {
        const subgroup_id_t subgroup = frame.subgroup;
        if(frame.kind == object) {
            tcp::socket& socket = *tcp_sockets.find_socket(peer);
            std::size_t size;
            socket.read(size);
            auto buffer = std::make_unique<uint8_t[]>(size);
            socket.read(buffer.get(), size);
            subgroup_objects.at(subgroup)->receive_object(buffer.get());
            for(const node_id_t donor : missing.at(subgroup).first) {
                write_to(donor, [=](tcp::socket& socket) { socket.write(Frame{received, subgroup, 0}); });
            }
            missing.erase(subgroup);
            return true;
        }
        if(!unanswered.count({peer, subgroup})) return false;
        if(frame.kind == received) {
            unanswered.erase({peer, subgroup});
            return true;
        }
        ReplicatedObject* state = subgroup_objects.at(subgroup);
        dbg_debug(vm_logger, "Sending the state of subgroup {} after version {} to node {}", subgroup, frame.value, peer);
        write_to(peer, [=, log_tail = frame.value](tcp::socket& socket) {
            if(state->is_persistent()) persistent::PersistentRegistry::setEarliestVersionToSerialize(log_tail);
            socket.write(Frame{object, subgroup, 0});
            state->send_object(socket);
        });
        return true;
    };
    const auto lose = [&](node_id_t peer) {
        lost_during_setup(peer);
        for(auto it = unanswered.lower_bound({peer, 0}); it != unanswered.end() && it->first == peer;) it = unanswered.erase(it);
        for(auto& entry : missing) {
            auto& [donors, next] = entry.second;
            if(donors[next] == peer) {
                ++next;
                ask(entry.first);
            }
        }
    };

    for(const auto& entry : missing) ask(entry.first);
    for(auto& early : std::exchange(early_state_frames, {})) {
        if(!handle(early.first, early.second)) early_state_frames.push_back(early);
    }
    while(!unanswered.empty() || !missing.empty()) {
        std::set<node_id_t> peers;
        for(const auto& entry : unanswered) peers.insert(entry.first);
        for(const auto& entry : missing) peers.insert(entry.second.first[entry.second.second]);
        bool idle = true;
        for(const node_id_t peer : peers) {
            tcp::socket* socket = tcp_sockets.find_socket(peer);
            const bool gone = !socket || socket->is_closed() || has_failed(peer);
            try {
                if(socket && socket->probe()) {
                    Frame frame;
                    socket->read(frame);
                    if(!handle(peer, frame)) early_state_frames.emplace_back(peer, frame);
                } else if(gone) {
                    lose(peer);
                } else {
                    continue;
                }
            } catch(tcp::socket_error&) {
                lose(peer);
            }
            idle = false;
            break;
        }
        if(idle) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    for(auto& entry : writing) entry.second.wait();
    if(!departing) early_state_frames.clear();
}

void ViewManager::update_tcp_connections() {
    for(const node_id_t& removed_id : next_view->departed) {
        dbg_debug(vm_logger, "Removing TCP connection for failed node {}", removed_id);
        tcp_sockets.delete_node(removed_id);
    }
    for(const node_id_t& joiner_id : next_view->joined) {
        if(tcp_sockets.add_node(joiner_id,
                                {next_view->member_ips_and_ports[next_view->rank_of(joiner_id)].ip_address,
                                 next_view->member_ips_and_ports[next_view->rank_of(joiner_id)].state_transfer_port})) {
            dbg_debug(vm_logger, "Established a state-transfer TCP connection to node {}", joiner_id);
        } else {
            // The next view will remove it again.
            lost_during_setup(joiner_id);
        }
    }
}

uint32_t ViewManager::compute_num_received_size(const View& view) {
    uint32_t num_received_size = 0;
    for(subgroup_id_t subgroup_num = 0; subgroup_num < view.subgroup_shard_views.size(); ++subgroup_num) {
        uint32_t max_shard_senders = 0;
        for(uint32_t shard_num = 0; shard_num < view.subgroup_shard_views[subgroup_num].size(); ++shard_num) {
            std::size_t shard_size = view.subgroup_shard_views[subgroup_num][shard_num].members.size();
            uint32_t num_shard_senders = view.subgroup_shard_views[subgroup_num][shard_num].num_senders();
            if(num_shard_senders > max_shard_senders) {
                max_shard_senders = shard_size;
            }
        }
        num_received_size += max_shard_senders;
    }
    return num_received_size;
}

void ViewManager::make_subgroup_maps(const SubgroupInfo& subgroup_info,
                                     const std::unique_ptr<View>& prev_view, View& curr_view) {
    int32_t initial_next_unassigned_rank = curr_view.next_unassigned_rank;
    curr_view.subgroup_shard_views.clear();
    curr_view.subgroup_ids_by_type_id.clear();
    subgroup_allocation_map_t subgroup_allocations;
    try {
        auto temp = subgroup_info.subgroup_membership_function(curr_view.subgroup_type_order,
                                                               prev_view, curr_view);
        //Hack to ensure RVO works even though subgroup_allocations had to be declared outside this scope
        subgroup_allocations = std::move(temp);
    } catch(subgroup_provisioning_exception& ex) {
        // Mark the view as inadequate and roll back everything done by allocation functions
        curr_view.is_adequately_provisioned = false;
        curr_view.next_unassigned_rank = initial_next_unassigned_rank;
        curr_view.subgroup_shard_views.clear();
        curr_view.subgroup_ids_by_type_id.clear();
        return;
    }
    /* Now that all the subgroups are fully provisioned, use subgroup_allocations to initialize
     * curr_view's subgroup_ids_by_type_id, my_subgroups, and subgroup_shard_views
     */
    for(subgroup_type_id_t subgroup_type_id = 0;
        subgroup_type_id < curr_view.subgroup_type_order.size();
        ++subgroup_type_id) {
        const std::type_index& subgroup_type = curr_view.subgroup_type_order[subgroup_type_id];
        subgroup_shard_layout_t& curr_type_subviews = subgroup_allocations[subgroup_type];
        std::size_t num_subgroups = curr_type_subviews.size();
        curr_view.subgroup_ids_by_type_id.emplace(subgroup_type_id, std::vector<subgroup_id_t>(num_subgroups));
        for(uint32_t subgroup_index = 0; subgroup_index < num_subgroups; ++subgroup_index) {
            // Assign this (type, index) pair a new unique subgroup ID
            subgroup_id_t curr_subgroup_id = curr_view.subgroup_shard_views.size();
            curr_view.subgroup_ids_by_type_id[subgroup_type_id][subgroup_index] = curr_subgroup_id;
            uint32_t num_shards = curr_type_subviews[subgroup_index].size();
            for(uint shard_num = 0; shard_num < num_shards; ++shard_num) {
                SubView& shard_view = curr_type_subviews[subgroup_index][shard_num];
                shard_view.my_rank = shard_view.rank_of(curr_view.members[curr_view.my_rank]);
                if(shard_view.my_rank != -1) {
                    // Initialize my_subgroups
                    curr_view.my_subgroups[curr_subgroup_id] = shard_num;
                }
                if(prev_view) {
                    // Initialize this shard's SubView.joined and SubView.departed
                    subgroup_id_t prev_subgroup_id = prev_view->subgroup_ids_by_type_id.at(subgroup_type_id)
                                                             .at(subgroup_index);
                    SubView& prev_shard_view = prev_view->subgroup_shard_views[prev_subgroup_id][shard_num];
                    shard_view.init_joined_departed(prev_shard_view);
                }
            }  // for(shard_num)
            /* Pull this shard->SubView mapping out of the subgroup allocation
             * and save it under its subgroup ID (which was subgroup_shard_views.size()).
             * This deletes it from the subgroup_shard_layout_t's outer vector. */
            curr_view.subgroup_shard_views.emplace_back(std::move(
                    subgroup_allocations[subgroup_type][subgroup_index]));
        }  //for(subgroup_index)
    }
}

std::tuple<uint32_t, uint32_t, uint32_t> ViewManager::derive_subgroup_settings(View& view,
                                                                               std::map<subgroup_id_t, SubgroupSettings>& subgroup_settings) {
    uint32_t num_received_offset = 0;
    uint32_t slot_offset = 0;
    uint32_t index_field_size = view.subgroup_shard_views.size();
    view.my_subgroups.clear();
    for(subgroup_id_t subgroup_id = 0; subgroup_id < view.subgroup_shard_views.size(); ++subgroup_id) {
        uint32_t num_shards = view.subgroup_shard_views.at(subgroup_id).size();
        uint32_t max_shard_senders = 0;
        uint32_t slot_size_for_subgroup = 0;
        uint64_t max_payload_size = 0;

        for(uint32_t shard_num = 0; shard_num < num_shards; ++shard_num) {
            SubView& shard_view = view.subgroup_shard_views.at(subgroup_id).at(shard_num);
            max_shard_senders = std::max(shard_view.num_senders(), max_shard_senders);

            const DerechoParams& profile = DerechoParams::from_profile(shard_view.profile);
            uint32_t slot_size_for_shard = profile.window_size * (profile.sst_max_msg_size + sizeof(uint64_t));
            uint64_t payload_size = profile.max_msg_size - sizeof(header);
            max_payload_size = std::max(payload_size, max_payload_size);
            view_max_rpc_reply_payload_size = std::max(
                    profile.max_reply_msg_size - sizeof(header),
                    view_max_rpc_reply_payload_size);
            slot_size_for_subgroup = std::max(slot_size_for_shard, slot_size_for_subgroup);
            view_max_rpc_window_size = std::max(profile.window_size, view_max_rpc_window_size);

            //Initialize my_rank in the SubView for this node's ID
            shard_view.my_rank = shard_view.rank_of(view.members[view.my_rank]);
            if(shard_view.my_rank != -1) {
                //Initialize my_subgroups
                view.my_subgroups[subgroup_id] = shard_num;
                //Save the settings for MulticastGroup
                subgroup_settings[subgroup_id] = {
                        shard_num,
                        (uint32_t)shard_view.my_rank,
                        shard_view.members,
                        shard_view.is_sender,
                        shard_view.sender_rank_of(shard_view.my_rank),
                        num_received_offset,
                        slot_offset,
                        subgroup_id,
                        shard_view.mode,
                        profile,
                };
            }
        }  // for(shard_num)
        num_received_offset += max_shard_senders;
        slot_offset += slot_size_for_subgroup;
        max_payload_sizes[subgroup_id] = max_payload_size;
    }  // for(subgroup_id)

    return {num_received_offset, slot_offset, index_field_size};
}

std::map<subgroup_id_t, uint64_t> ViewManager::get_max_payload_sizes() {
    return max_payload_sizes;
}

uint64_t ViewManager::get_subgroup_max_payload_size(subgroup_type_id_t subgroup_type, uint32_t subgroup_index) {
    shared_lock_t read_lock(view_mutex);
    subgroup_id_t subgroup_id = curr_view->subgroup_ids_by_type_id.at(subgroup_type).at(subgroup_index);
    return max_payload_sizes.at(subgroup_id);
}

std::map<node_id_t, std::pair<ip_addr_t, uint16_t>>
ViewManager::make_member_ips_and_ports_map(const View& view, const PortType port) {
    std::map<node_id_t, std::pair<ip_addr_t, uint16_t>> member_ips_and_ports_map;
    size_t num_members = view.members.size();
    for(uint i = 0; i < num_members; ++i) {
        if(!view.failed[i]) {
            switch(port) {
                case PortType::GMS:
                    member_ips_and_ports_map[view.members[i]] = {
                            view.member_ips_and_ports[i].ip_address,
                            view.member_ips_and_ports[i].gms_port};
                    break;
                case PortType::TRANSFER:
                    member_ips_and_ports_map[view.members[i]] = {
                            view.member_ips_and_ports[i].ip_address,
                            view.member_ips_and_ports[i].state_transfer_port};
                    break;
                case PortType::SST:
                    member_ips_and_ports_map[view.members[i]] = {
                            view.member_ips_and_ports[i].ip_address,
                            view.member_ips_and_ports[i].sst_port};
                    break;
                case PortType::RDMC:
                    member_ips_and_ports_map[view.members[i]] = {
                            view.member_ips_and_ports[i].ip_address,
                            view.member_ips_and_ports[i].rdmc_port};
                    break;
                case PortType::EXTERNAL:
                    member_ips_and_ports_map[view.members[i]] = {
                            view.member_ips_and_ports[i].ip_address,
                            view.member_ips_and_ports[i].external_port};
            }
        }
    }
    return member_ips_and_ports_map;
}

std::unique_ptr<View> ViewManager::make_next_view(const std::unique_ptr<View>& curr_view,
                                                  const DerechoSST& gmsSST) {
    // Get a static copy of the logger pointer local to this function
    // Since the function is only called after ViewManager is constructed,
    // the logger will exist by the time this static variable is initialized
    static std::shared_ptr<spdlog::logger> static_vm_logger = spdlog::get(LoggerFactory::VIEWMANAGER_LOGGER_NAME);
    const int32_t my_rank = curr_view->my_rank;
    std::set<int> leave_ranks;
    std::set<int> next_leave_ranks;
    std::vector<int> join_indexes;
    // Find out which changes to install by searching through the list of committed
    // changes and sorting them into joins and leaves. Changes after the end_of_view
    // marker won't be installed yet, but leaves should be marked as "failed" in the
    // next view so that the SST doesn't attempt to set up connections with them.
    const int valid_changes = gmsSST.num_changes[my_rank]
                              - gmsSST.num_installed[my_rank];
    bool end_of_view_found = false;
    for(int change_index = 0; change_index < valid_changes; change_index++) {
        node_id_t change_id = gmsSST.changes[my_rank][change_index].change_id;
        int change_rank = curr_view->rank_of(change_id);
        if(change_rank != -1) {
            if(end_of_view_found) {
                next_leave_ranks.emplace(change_rank);
            } else {
                leave_ranks.emplace(change_rank);
            }
        } else if(!end_of_view_found) {
            join_indexes.emplace_back(change_index);
        }
        if(gmsSST.changes[my_rank][change_index].end_of_view) {
            end_of_view_found = true;
        }
    }

    int next_num_members = curr_view->num_members - leave_ranks.size() + join_indexes.size();
    // Initialize the next view
    std::vector<node_id_t> joined, members(next_num_members), departed;
    std::vector<char> failed(next_num_members);
    std::vector<IpAndPorts> member_ips_and_ports(next_num_members);
    int next_unassigned_rank = curr_view->next_unassigned_rank;
    for(std::size_t i = 0; i < join_indexes.size(); ++i) {
        const int join_index = join_indexes[i];
        node_id_t joiner_id = gmsSST.changes[my_rank][join_index].change_id;
        struct in_addr joiner_ip_packed;
        joiner_ip_packed.s_addr = gmsSST.joiner_ips[my_rank][join_index];
        char* joiner_ip_cstr = inet_ntoa(joiner_ip_packed);
        std::string joiner_ip(joiner_ip_cstr);

        joined.emplace_back(joiner_id);
        // New members go at the end of the members list, but it may shrink in the new view
        int new_member_rank = curr_view->num_members - leave_ranks.size() + i;
        members[new_member_rank] = joiner_id;
        member_ips_and_ports[new_member_rank] = {joiner_ip,
                                                 gmsSST.joiner_gms_ports[my_rank][join_index],
                                                 gmsSST.joiner_state_transfer_ports[my_rank][join_index],
                                                 gmsSST.joiner_sst_ports[my_rank][join_index],
                                                 gmsSST.joiner_rdmc_ports[my_rank][join_index],
                                                 gmsSST.joiner_external_ports[my_rank][join_index]};
        dbg_debug(static_vm_logger, "Next view will add new member with ID {}", joiner_id);
    }
    for(const auto& leaver_rank : leave_ranks) {
        departed.emplace_back(curr_view->members[leaver_rank]);
        // Decrement next_unassigned_rank for every failure,
        // unless the failed node wasn't assigned to a subgroup anyway
        if(leaver_rank <= curr_view->next_unassigned_rank) {
            next_unassigned_rank--;
        }
    }
    dbg_debug(static_vm_logger, "Next view will exclude {} failed members. Also, {} members have already failed in the next view", leave_ranks.size(), next_leave_ranks.size());

    // Copy member information, excluding the members that have been removed
    int new_rank = 0;
    for(int old_rank = 0; old_rank < curr_view->num_members; ++old_rank) {
        // This is why leave_ranks needs to be a set
        if(leave_ranks.find(old_rank) == leave_ranks.end()) {
            members[new_rank] = curr_view->members[old_rank];
            member_ips_and_ports[new_rank] = curr_view->member_ips_and_ports[old_rank];
            failed[new_rank] = curr_view->failed[old_rank];
            //Ensure that members that are about to be removed are marked as failed
            if(next_leave_ranks.find(old_rank) != next_leave_ranks.end()) {
                failed[new_rank] = true;
            }
            ++new_rank;
        }
    }

    // Initialize my_rank in next_view
    int32_t my_new_rank = -1;
    node_id_t myID = curr_view->members[my_rank];
    for(int i = 0; i < next_num_members; ++i) {
        if(members[i] == myID) {
            my_new_rank = i;
            break;
        }
    }
    if(my_new_rank == -1) {
        throw derecho_exception("Some other node reported that I failed.  Node " + std::to_string(myID) + " terminating.");
    }

    auto next_view = std::make_unique<View>(
            curr_view->vid + 1, members, member_ips_and_ports, failed, joined,
            departed, my_new_rank, next_unassigned_rank,
            curr_view->subgroup_type_order);
    return next_view;
}

vector_int64_2d ViewManager::old_shard_leaders_by_new_ids(const View& curr_view,
                                                          const View& next_view) {
    std::vector<std::vector<int64_t>> old_shard_leaders_by_new_id(next_view.subgroup_shard_views.size());
    for(const auto& type_to_old_ids : curr_view.subgroup_ids_by_type_id) {
        for(uint32_t subgroup_index = 0; subgroup_index < type_to_old_ids.second.size(); ++subgroup_index) {
            subgroup_id_t old_subgroup_id = type_to_old_ids.second[subgroup_index];
            //The subgroup is uniquely identified by (type ID, subgroup index) in both old and new views
            subgroup_id_t new_subgroup_id = next_view.subgroup_ids_by_type_id.at(type_to_old_ids.first)
                                                    .at(subgroup_index);
            std::size_t new_num_shards = next_view.subgroup_shard_views[new_subgroup_id].size();
            old_shard_leaders_by_new_id[new_subgroup_id].resize(new_num_shards, -1);
            for(uint32_t shard_num = 0; shard_num < new_num_shards; ++shard_num) {
                int64_t old_shard_leader = -1;
                //Raw subgroups don't have any state to send to new members, so they have no leaders
                if(curr_view.subgroup_type_order.at(type_to_old_ids.first)
                   != std::type_index(typeid(RawObject))) {
                    int old_shard_leader_rank = curr_view.subview_rank_of_shard_leader(old_subgroup_id, shard_num);
                    if(old_shard_leader_rank >= 0) {
                        old_shard_leader = curr_view.subgroup_shard_views[old_subgroup_id][shard_num]
                                                   .members[old_shard_leader_rank];
                    }
                }
                old_shard_leaders_by_new_id[new_subgroup_id][shard_num] = old_shard_leader;
            }  // for(shard_num)
        }      // for(subgroup_index)
    }          // for(type_to_old_ids)
    return old_shard_leaders_by_new_id;
}

bool ViewManager::suspected_not_equal(const DerechoSST& gmsSST, const std::vector<bool>& old) {
    for(unsigned int r = 0; r < gmsSST.get_num_rows(); r++) {
        if(old[r]) continue;
        for(size_t who = 0; who < gmsSST.suspected.size(); who++) {
            if(gmsSST.suspected[r][who] && !old[who]) {
                return true;
            }
        }
    }
    return false;
}

void ViewManager::copy_suspected(const DerechoSST& gmsSST, std::vector<bool>& old) {
    for(size_t who = 0; who < gmsSST.suspected.size(); ++who) {
        old[who] = gmsSST.suspected[gmsSST.get_local_index()][who];
    }
}

bool ViewManager::changes_contains(const DerechoSST& gmsSST, const node_id_t q) {
    const int myRow = gmsSST.get_local_index();
    const int changes_length = gmsSST.num_changes[myRow] - gmsSST.num_installed[myRow];
    for(int p_index = 0; p_index < changes_length; p_index++) {
        const node_id_t p(const_cast<uint16_t&>(gmsSST.changes[myRow][p_index].change_id));
        if(p == q) {
            return true;
        }
    }
    return false;
}

bool ViewManager::changes_includes_end_of_view(const DerechoSST& gmsSST, const int rank_of_leader) {
    const int changes_length = gmsSST.num_changes[rank_of_leader] - gmsSST.num_installed[rank_of_leader];
    for(int i = 0; i < changes_length; ++i) {
        if(gmsSST.changes[rank_of_leader][i].end_of_view) {
            return true;
        }
    }
    return false;
}

bool ViewManager::end_of_view_committed(const DerechoSST& gmsSST, const int rank_of_leader) {
    const int committed_length = gmsSST.num_committed[rank_of_leader] - gmsSST.num_installed[rank_of_leader];
    for(int i = 0; i < committed_length; ++i) {
        if(gmsSST.changes[rank_of_leader][i].end_of_view) {
            return true;
        }
    }
    return false;
}

int ViewManager::agreed_changes(const DerechoSST& gmsSST, const View& curr_view) {
    const int my_rank = curr_view.my_rank;
    const int length = gmsSST.num_changes[my_rank] - gmsSST.num_installed[my_rank];
    int batch = 0;
    while(batch < length && !gmsSST.changes[my_rank][batch].end_of_view) ++batch;
    if(batch >= length) return gmsSST.num_installed[my_rank];
    ++batch;
    const int last_change = gmsSST.num_installed[my_rank] + batch;
    for(int rank = 0; rank < curr_view.num_members; ++rank) {
        if(curr_view.failed[rank]) continue;
        if(__atomic_load_n(&gmsSST.num_acked[rank], __ATOMIC_ACQUIRE) < last_change
           || !same_changes(gmsSST, my_rank, rank, batch)) {
            return gmsSST.num_installed[my_rank];
        }
    }
    return last_change;
}

bool ViewManager::same_changes(const DerechoSST& gmsSST, const int rank, const int other_rank, const int length) {
    for(int i = 0; i < length; ++i) {
        const auto& change = gmsSST.changes[rank][i];
        const auto& other = gmsSST.changes[other_rank][i];
        if(change.change_id != other.change_id || change.end_of_view != other.end_of_view) return false;
    }
    return true;
}

bool ViewManager::previous_leaders_suspected(const DerechoSST& gmsSST, const View& curr_view) {
    const int rank_of_leader = curr_view.find_rank_of_leader();
    //For each non-failed member, check if that node suspects all ranks lower than the current leader
    for(uint row = 0; row < gmsSST.get_num_rows(); ++row) {
        if(!curr_view.failed[row]) {
            for(int previous_leader_rank = 0;
                previous_leader_rank < rank_of_leader;
                ++previous_leader_rank) {
                if(!gmsSST.suspected[row][previous_leader_rank]) {
                    return false;
                }
            }
        }
    }
    return true;
}

/*
 * Note that if a prior leader proposed some changes but the change marked
 * "end of view" didn't reach any live node, we might not use those proposed
 * changes because we only copy proposals from another row if we find the "end
 * of view" marker. This should very rarely happen, since the prior leader will
 * wait to propose an entire batch of changes at once, including the "end of
 * view" change; it will only happen if the SST push of the changes vector only
 * partially finishes before the leader crashes.
 */
bool ViewManager::copy_prior_leader_proposals(DerechoSST& gmsSST) {
    static std::shared_ptr<spdlog::logger> static_vm_logger = spdlog::get(LoggerFactory::VIEWMANAGER_LOGGER_NAME);
    const int my_rank = gmsSST.get_local_index();
    const int my_changes_length = gmsSST.num_changes[my_rank] - gmsSST.num_installed[my_rank];
    bool prior_changes_found = false;
    int prior_leader_rank = -1;
    int longest_changes_rank = my_rank;
    int longest_changes_length = my_changes_length;
    //Look through the SST in ascending rank order to see if anyone has
    //acknowledged a change from a prior leader that I do not have
    for(uint check_rank = 0; check_rank < gmsSST.get_num_rows(); ++check_rank) {
        const int changes_length = gmsSST.num_changes[check_rank]
                                   - gmsSST.num_installed[check_rank];
        bool first_prior_change_found = false;
        bool end_of_view_found = false;
        for(int i = 0; i < changes_length; ++i) {
            if(!first_prior_change_found
               && (i >= longest_changes_length
                   || (gmsSST.changes[check_rank][i].change_id != gmsSST.changes[longest_changes_rank][i].change_id
                       && gmsSST.changes[check_rank][i].leader_id >= prior_leader_rank))) {
                first_prior_change_found = true;
                prior_leader_rank = gmsSST.changes[check_rank][i].leader_id;
                dbg_debug(static_vm_logger, "Found changes in row {} proposed by leader {}", check_rank, prior_leader_rank);
            }
            if(first_prior_change_found && !end_of_view_found
               && gmsSST.changes[check_rank][i].end_of_view) {
                end_of_view_found = true;
                //We found an entire batch of changes proposed by the previous leader, so we can use this row
                prior_changes_found = true;
                dbg_debug(static_vm_logger, "Found end-of-view marker in row {}. Setting longest_changes_rank = {}, longest_changes_length = {}", check_rank, check_rank, changes_length);
                longest_changes_rank = check_rank;
                longest_changes_length = changes_length;
            } else if(first_prior_change_found && end_of_view_found
                      && gmsSST.changes[check_rank][i].leader_id >= prior_leader_rank) {
                //There might be changes from a succession of leaders, so we still
                //need to update prior_leader_rank after the first end-of-view is found
                prior_leader_rank = gmsSST.changes[check_rank][i].leader_id;
            }
        }
    }
    if(prior_changes_found) {
        //Note that this function is called before proposing any changes as the new leader
        //so it's OK to clobber the entire local changes vector
        dbg_debug(static_vm_logger, "Re-proposing changes from prior leader at rank {}, found in row {}. Num_changes is now {}", prior_leader_rank, longest_changes_rank, gmsSST.num_changes[prior_leader_rank]);
        gmssst::set(gmsSST.changes[my_rank], gmsSST.changes[longest_changes_rank],
                    gmsSST.changes.size());
        gmssst::set(gmsSST.num_changes[my_rank], gmsSST.num_changes[longest_changes_rank]);
        gmssst::set(gmsSST.joiner_ips[my_rank], gmsSST.joiner_ips[longest_changes_rank],
                    gmsSST.joiner_ips.size());
        gmssst::set(gmsSST.joiner_gms_ports[my_rank], gmsSST.joiner_gms_ports[longest_changes_rank],
                    gmsSST.joiner_gms_ports.size());
        gmssst::set(gmsSST.joiner_state_transfer_ports[my_rank], gmsSST.joiner_state_transfer_ports[longest_changes_rank],
                    gmsSST.joiner_state_transfer_ports.size());
        gmssst::set(gmsSST.joiner_sst_ports[my_rank], gmsSST.joiner_sst_ports[longest_changes_rank],
                    gmsSST.joiner_sst_ports.size());
        gmssst::set(gmsSST.joiner_rdmc_ports[my_rank], gmsSST.joiner_rdmc_ports[longest_changes_rank],
                    gmsSST.joiner_rdmc_ports.size());
        gmssst::set(gmsSST.joiner_external_ports[my_rank], gmsSST.joiner_external_ports[longest_changes_rank],
                    gmsSST.joiner_external_ports.size());
    }
    return prior_changes_found;
}

void ViewManager::log_ragged_trim(int32_t ballot) {
    const int me = curr_view->my_rank;
    for_each_shard(*curr_view, [&](subgroup_id_t subgroup, uint32_t shard, const SubView&, uint32_t senders, uint32_t, uint32_t trim) {
        // A shard with no survivors has no trim. A restart must use what its members have on disk.
        if(!senders || curr_view->gmsSST->global_min[me][trim] == no_trim) return;
        std::vector<int32_t> last(senders);
        for(uint32_t sender = 0; sender < senders; ++sender) last[sender] = curr_view->gmsSST->global_min[me][trim + sender];
        RaggedTrim record{subgroup, shard, curr_view->vid, ballot, last};
        persistent::saveObject(record, ragged_trim_filename(subgroup, shard).c_str());
    });
}

/* ------------- 4. Public-Interface methods of ViewManager ------------- */

void ViewManager::report_failure(const node_id_t who) {
    // keep calm
    if(bSilent) {
        return;
    }
    const int failed_rank = curr_view->rank_of(who);
    dbg_debug(vm_logger, "Node ID {} failure reported; marking suspected[{}]", who, failed_rank);
    if(failed_rank == -1) {
        //Belated failure report of a node that has already been removed
        return;
    }
    gmssst::set(curr_view->gmsSST->suspected[curr_view->my_rank][failed_rank], true);
    int failed_cnt = 0;
    int rip_cnt = 0;
    for(std::size_t r = 0; r < curr_view->gmsSST->suspected.size(); r++) {
        if(curr_view->gmsSST->rip[r]) {
            ++rip_cnt;
        } else if(curr_view->gmsSST->suspected[curr_view->my_rank][r]) {
            ++failed_cnt;
        }
    }

    if(!curr_view->gmsSST->rip[curr_view->my_rank]
       && failed_cnt != 0 && (failed_cnt >= (curr_view->num_members - rip_cnt + 1) / 2)) {
        if(disable_partitioning_safety) {
            dbg_warn(vm_logger, "Potential partitioning event, but partitioning safety is disabled. failed_cnt = {} but num_members - rip_cnt + 1 = {}",
                     failed_cnt, curr_view->num_members - rip_cnt + 1);
        } else {
            throw derecho_partitioning_exception(failed_cnt, curr_view->num_members - rip_cnt + 1);
        }
    }
    curr_view->gmsSST->put(curr_view->gmsSST->suspected, failed_rank);
}

void ViewManager::silence() {
    bSilent = true;
}

void ViewManager::leave() {
    shared_lock_t lock(view_mutex);
    dbg_debug(vm_logger, "Cleanly leaving the group.");
    curr_view->multicast_group->wedge();
    curr_view->gmsSST->predicates.clear();
    gmssst::set(curr_view->gmsSST->suspected[curr_view->my_rank][curr_view->my_rank], true);
    curr_view->gmsSST->put(curr_view->gmsSST->suspected, curr_view->my_rank);
    curr_view->gmsSST->rip[curr_view->my_rank] = true;
    curr_view->gmsSST->put_with_completion(curr_view->gmsSST->rip.get_base() - curr_view->gmsSST->getBaseAddress(),
                                           sizeof(curr_view->gmsSST->rip[0]));
    thread_shutdown = true;
}

void ViewManager::send(subgroup_id_t subgroup_num, long long unsigned int payload_size,
                       const std::function<void(uint8_t* buf)>& msg_generator, bool cooked_send) {
    shared_lock_t lock(view_mutex);
    view_change_cv.wait(lock, [&]() {
        return curr_view->multicast_group->send(subgroup_num, payload_size,
                                                msg_generator, cooked_send);
    });
}

const uint64_t ViewManager::compute_global_stability_frontier(subgroup_id_t subgroup_num) {
    shared_lock_t lock(view_mutex);
    return curr_view->multicast_group->compute_global_stability_frontier(subgroup_num);
}

const persistent::version_t ViewManager::get_global_persistence_frontier(subgroup_id_t subgroup_num) const {
    return curr_view->multicast_group->get_global_persistence_frontier(subgroup_num);
}

bool ViewManager::wait_for_global_persistence_frontier(subgroup_id_t subgroup_num, persistent::version_t version) const {
    return curr_view->multicast_group->wait_for_global_persistence_frontier(subgroup_num, version);
}

const persistent::version_t ViewManager::get_global_verified_frontier(subgroup_id_t subgroup_num) const {
    return curr_view->multicast_group->get_global_verified_frontier(subgroup_num);
}

void ViewManager::add_view_upcall(const view_upcall_t& upcall) {
    view_upcalls.emplace_back(upcall);
}

std::vector<node_id_t> ViewManager::get_members() {
    shared_lock_t read_lock(view_mutex);
    return curr_view->members;
}

std::vector<IpAndPorts> ViewManager::get_member_addresses() {
    shared_lock_t read_lock(view_mutex);
    return curr_view->member_ips_and_ports;
}

int32_t ViewManager::get_my_rank() {
    shared_lock_t read_lock(view_mutex);
    return curr_view->my_rank;
}

std::vector<std::vector<node_id_t>> ViewManager::get_subgroup_members(subgroup_type_id_t subgroup_type, uint32_t subgroup_index) {
    shared_lock_t read_lock(view_mutex);
    subgroup_id_t subgroup_id = curr_view->subgroup_ids_by_type_id.at(subgroup_type).at(subgroup_index);
    std::vector<std::vector<node_id_t>> subgroup_members;
    for(const auto& shard_view : curr_view->subgroup_shard_views.at(subgroup_id)) {
        subgroup_members.push_back(shard_view.members);
    }
    return subgroup_members;
}

std::vector<std::vector<IpAndPorts>> ViewManager::get_subgroup_member_addresses(subgroup_type_id_t subgroup_type, uint32_t subgroup_index) {
    shared_lock_t read_lock(view_mutex);
    subgroup_id_t subgroup_id = curr_view->subgroup_ids_by_type_id.at(subgroup_type).at(subgroup_index);
    std::vector<std::vector<IpAndPorts>> subgroup_member_ips;
    for(const auto& shard_view : curr_view->subgroup_shard_views.at(subgroup_id)) {
        subgroup_member_ips.push_back(shard_view.member_ips_and_ports);
    }
    return subgroup_member_ips;
}

std::size_t ViewManager::get_number_of_shards_in_subgroup(subgroup_type_id_t subgroup_type, uint32_t subgroup_index) {
    shared_lock_t read_lock(view_mutex);
    subgroup_id_t subgroup_id = curr_view->subgroup_ids_by_type_id.at(subgroup_type).at(subgroup_index);
    return curr_view->subgroup_shard_views.at(subgroup_id).size();
}

uint32_t ViewManager::get_num_subgroups(subgroup_type_id_t subgroup_type) {
    shared_lock_t read_lock(view_mutex);
    return curr_view->subgroup_ids_by_type_id.at(subgroup_type).size();
}

int32_t ViewManager::get_my_shard(subgroup_type_id_t subgroup_type, uint32_t subgroup_index) {
    shared_lock_t read_lock(view_mutex);
    subgroup_id_t subgroup_id = curr_view->subgroup_ids_by_type_id.at(subgroup_type).at(subgroup_index);
    auto find_id_result = curr_view->my_subgroups.find(subgroup_id);
    if(find_id_result == curr_view->my_subgroups.end()) {
        return -1;
    } else {
        return find_id_result->second;
    }
}

std::vector<uint32_t> ViewManager::get_my_subgroup_indexes(subgroup_type_id_t subgroup_type) {
    std::vector<uint32_t> my_indexes;
    shared_lock_t read_lock(view_mutex);
    //The indexes of this vector are the subgroup indexes for the type
    const std::vector<subgroup_id_t>& subgroup_ids_of_type = curr_view->subgroup_ids_by_type_id.at(subgroup_type);
    for(uint32_t subgroup_index = 0; subgroup_index < subgroup_ids_of_type.size(); ++subgroup_index) {
        if(curr_view->my_subgroups.find(subgroup_ids_of_type[subgroup_index]) != curr_view->my_subgroups.end()) {
            my_indexes.push_back(subgroup_index);
        }
    }
    return my_indexes;
}

bool ViewManager::subgroup_is_persistent(subgroup_id_t subgroup_id) const {
    return subgroup_objects.at(subgroup_id)->is_persistent();
}

bool ViewManager::subgroup_is_signed(subgroup_id_t subgroup_id) const {
    return subgroup_objects.at(subgroup_id)->is_signed();
}

void ViewManager::barrier_sync() {
    shared_lock_t read_lock(view_mutex);
    curr_view->gmsSST->sync_with_members();
}

SharedLockedReference<View> ViewManager::get_current_view() {
    shared_lock_t held(view_mutex);
    assert(curr_view);
    return SharedLockedReference<View>(*curr_view, std::move(held));
}

View& ViewManager::unsafe_get_current_view() {
    assert(curr_view);
    return *curr_view;
}

SharedLockedReference<const View> ViewManager::get_current_or_restart_view() {
    shared_lock_t held(view_mutex);
    if(restart_leader_state_machine) {
        //If this node is the restart leader, the "current view" that it's trying to set up is actually
        //the restart view from RestartLeaderState, not curr_view.
        return SharedLockedReference<const View>(restart_leader_state_machine->get_restart_view(), std::move(held));
    } else {
        return SharedLockedReference<const View>(*curr_view, std::move(held));
    }
}

LockedReference<std::unique_lock<std::mutex>, tcp::socket> ViewManager::get_transfer_socket(node_id_t member_id) {
    return tcp_sockets.get_socket(member_id);
}

void ViewManager::debug_print_status() const {
    std::cout << "curr_view = " << curr_view->debug_string() << std::endl;
}
} /* namespace derecho */
