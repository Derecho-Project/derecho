#include <derecho/core/detail/connection_manager.hpp>

#include <algorithm>
#include <cassert>
#include <iostream>
#include <set>
#include <thread>

namespace tcp {
void tcp_connections::set_failure_check(std::function<bool(node_id_t)> check, std::chrono::milliseconds limit,
                                        bool always_listening) {
    std::lock_guard<std::mutex> lock(sockets_mutex);
    peer_failed = std::move(check);
    setup_limit = limit;
    refusal_is_final = always_listening;
    for(auto& entry : sockets) watch(entry.first);
}

void tcp_connections::watch(node_id_t other_id) {
    if(peer_failed) sockets.at(other_id).set_give_up([this, other_id] { return peer_failed(other_id); });
}

socket* tcp_connections::find_socket(node_id_t node_id) {
    std::lock_guard<std::mutex> lock(sockets_mutex);
    const auto it = sockets.find(node_id);
    return it == sockets.end() ? nullptr : &it->second;
}

bool tcp_connections::is_lost(node_id_t node_id) {
    std::lock_guard<std::mutex> lock(sockets_mutex);
    const auto it = sockets.find(node_id);
    return it == sockets.end() || it->second.is_closed() || (peer_failed && peer_failed(node_id));
}

bool tcp_connections::is_closed(node_id_t node_id) {
    std::unique_lock<std::mutex> lock(sockets_mutex, std::try_to_lock);
    if(!lock) return false;
    const auto it = sockets.find(node_id);
    return it == sockets.end() || it->second.is_closed();
}

bool tcp_connections::add_connection(const node_id_t other_id,
                                     const std::pair<ip_addr_t, uint16_t>& other_ip_and_port) {
    const auto deadline = std::chrono::steady_clock::now() + setup_limit;
    const auto abandon = [&] { return peer_failed(other_id) || std::chrono::steady_clock::now() >= deadline; };
    if(other_id < my_id) {
        try {
            if(peer_failed) {
                socket s;
                while(const int error = s.try_connect(other_ip_and_port.first, other_ip_and_port.second, 200)) {
                    if(abandon() || (refusal_is_final && error == ECONNREFUSED)) throw connection_failure(other_ip_and_port.first);
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
                sockets[other_id] = std::move(s);
                sockets[other_id].set_give_up(abandon);
            } else {
                sockets[other_id] = socket(other_ip_and_port.first, other_ip_and_port.second);
            }
        } catch(connection_failure&) {
            sockets.erase(other_id);
            std::cerr << "WARNING: failed to connect to node " << other_id << " at "
                      << other_ip_and_port.first << ":" << other_ip_and_port.second << std::endl;
            return false;
        }

        node_id_t remote_id = 0;

        try {
            sockets[other_id].exchange(my_id, remote_id);
        } catch(socket_error&) {
            std::cerr << "WARNING: failed to exchange rank with node "
                      << other_id << " at " << other_ip_and_port.first << ":" << other_ip_and_port.second
                      << std::endl;
            sockets.erase(other_id);
            return false;
        }
        if(remote_id != other_id) {
            std::cerr << "WARNING: node at " << other_ip_and_port.first << ":" << other_ip_and_port.second
                      << " replied with wrong id (expected " << other_id
                      << " but got " << remote_id << ")" << std::endl;

            sockets.erase(other_id);
            return false;
        }
        sockets[other_id].set_give_up(nullptr);
        watch(other_id);
        return true;
    } else if(other_id > my_id) {
        while(true) {
            try {
                socket s;
                if(peer_failed) {
                    auto accepted = conn_listener->try_accept(50);
                    if(!accepted) {
                        // A joining node gives up if its contact dies, and will never
                        // call. Its own listener shows whether it is still there.
                        socket probe;
                        if(abandon()
                           || (refusal_is_final && probe.try_connect(other_ip_and_port.first, other_ip_and_port.second, 50) == ECONNREFUSED)) return false;
                        continue;
                    }
                    s = std::move(*accepted);
                    s.set_give_up(abandon);
                } else {
                    s = conn_listener->accept();
                }

                node_id_t remote_id = 0;
                try {
                    s.exchange(my_id, remote_id);
                } catch(socket_error&) {
                    // Whoever this was has gone. The node we want may still come.
                    if(peer_failed && !abandon()) continue;
                    throw;
                }

                sockets[remote_id] = std::move(s);
                sockets[remote_id].set_give_up(nullptr);
                watch(remote_id);
                //If the connection we got wasn't the intended node, keep
                //looping and try again; there must be multiple nodes connecting
                //simultaneously
                if(remote_id == other_id)
                    return true;

            } catch(connection_failure&) {
                std::cerr << "Got error while attempting to listen on port " << conn_listener->get_listening_port()
                          << std::endl;
                return false;
            } catch(socket_error&) {
                std::cerr << "WARNING: failed to exchange id with node " << other_id
                          << std::endl;
                return false;
            }
        }
    }

    return false;
}

tcp_connections::tcp_connections(node_id_t my_id, uint16_t my_port)
        : my_id(my_id),
          conn_listener(std::make_unique<connection_listener>(my_port)) {
}

tcp_connections::tcp_connections(node_id_t my_id)
        : my_id(my_id) {}

void tcp_connections::destroy() {
    std::lock_guard<std::mutex> lock(sockets_mutex);
    sockets.clear();
    conn_listener.reset();
}

void tcp_connections::write(node_id_t node_id, uint8_t const* buffer,
                            size_t size) {
    std::lock_guard<std::mutex> lock(sockets_mutex);
    const auto it = sockets.find(node_id);
    assert(it != sockets.end());
    it->second.write(buffer, size);
}

void tcp_connections::write_all(uint8_t const* buffer, size_t size) {
    std::lock_guard<std::mutex> lock(sockets_mutex);
    for(auto& p : sockets) {
        if(p.first == my_id) {
            continue;
        }
        p.second.write(buffer, size);
    }
}

void tcp_connections::read(node_id_t node_id, uint8_t* buffer,
                           size_t size) {
    std::lock_guard<std::mutex> lock(sockets_mutex);
    const auto it = sockets.find(node_id);
    assert(it != sockets.end());
    it->second.read(buffer, size);
}

bool tcp_connections::add_node(node_id_t new_id, const std::pair<ip_addr_t, uint16_t>& new_ip_addr_and_port) {
    std::lock_guard<std::mutex> lock(sockets_mutex);
    assert(new_id != my_id);
    //If there's already a connection to this ID, just return "success"
    if(sockets.count(new_id) > 0)
        return true;
    return add_connection(new_id, new_ip_addr_and_port);
}

bool tcp_connections::delete_node(node_id_t remove_id) {
    std::lock_guard<std::mutex> lock(sockets_mutex);
    return (sockets.erase(remove_id) > 0);
}

bool tcp_connections::contains_node(node_id_t node_id) {
    std::lock_guard<std::mutex> lock(sockets_mutex);
    return (sockets.find(node_id) != sockets.end());
}

int32_t tcp_connections::probe_all() {
    std::lock_guard<std::mutex> lock(sockets_mutex);
    for(auto& p : sockets) {
        bool new_data_available = p.second.probe();
        if(new_data_available == true) {
            return p.first;
        }
    }
    return -1;
}

void tcp_connections::filter_to(const std::vector<node_id_t>& live_nodes_list) {
    std::vector<node_id_t> sorted_nodes_list(live_nodes_list.size());
    //There's nothing "partial" about this. Make a sorted copy of live_nodes_list.
    std::partial_sort_copy(live_nodes_list.begin(), live_nodes_list.end(),
                           sorted_nodes_list.begin(), sorted_nodes_list.end());
    std::lock_guard<std::mutex> lock(sockets_mutex);
    for(auto socket_map_iter = sockets.begin(); socket_map_iter != sockets.end();) {
        if(!std::binary_search(sorted_nodes_list.begin(),
                               sorted_nodes_list.end(),
                               socket_map_iter->first)) {
            //If the node ID is not in the list, delete the socket
            socket_map_iter = sockets.erase(socket_map_iter);
        } else {
            socket_map_iter++;
        }
    }
}

derecho::LockedReference<std::unique_lock<std::mutex>, socket> tcp_connections::get_socket(node_id_t node_id) {
    return derecho::LockedReference<std::unique_lock<std::mutex>, socket>(sockets.at(node_id), sockets_mutex);
}
}  // namespace tcp
