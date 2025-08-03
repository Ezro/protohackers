package budget_chat

import "core:fmt"
import "core:log"
import "core:math/rand"
import "core:mem"
import "core:mem/virtual"
import "core:net"
import "core:os"
import "core:slice"
import "core:strconv"
import "core:strings"
import "core:sync"
import "core:thread"

ClientData :: struct {
	client_id: i64,
	endpoint:  net.Endpoint,
	socket:    net.TCP_Socket,
	name:      string,
}
clients_mutex: sync.Mutex
clients: [dynamic]^ClientData
client_map: map[i64]^ClientData
logger := log.create_console_logger(lowest = log.Level.Debug)

main :: proc() {
	context.logger = logger
	port := 8096
	endpoint := net.Endpoint {
		address = net.IP4_Address([4]u8{0, 0, 0, 0}),
		port    = port,
	}
	listen_socket, listen_error := net.listen_tcp(endpoint)
	if listen_error != nil {
		fmt.printf("Error listening on port %d: %v", port, listen_error)
		os.exit(1)
	}
	log.infof("Listening on port %d", port)
	thread_pool: thread.Pool
	thread.pool_init(&thread_pool, context.allocator, 16)
	thread.pool_start(&thread_pool)
	for {
		client_socket, client_endpoint, accept_error := net.accept_tcp(listen_socket)
		if accept_error != nil {
			log.errorf("Error accepting connection: %v", accept_error)
			continue
		}
		client_data, client_data_allocator_error := new(ClientData)
		if client_data_allocator_error != nil {
			log.errorf("Error allocating client data: %v", client_data_allocator_error)
			net.close(client_socket)
			continue
		}
		client_data.endpoint = client_endpoint
		client_data.socket = client_socket
		thread.pool_add_task(&thread_pool, context.allocator, handle_client, client_data)
	}
}

handle_client :: proc(t: thread.Task) {
	context.logger = logger
	client_data := cast(^ClientData)t.data
	client_data.client_id = rand.int63()
	welcome_message := "Welcome to budgetchat! What shall I call you?\n"
	net.send_tcp(client_data.socket, transmute([]u8)welcome_message)
	for {
		recv_buffer: [1024]byte
		message, done := receive_message(client_data.socket, recv_buffer[:])
		if done {
			break
		}
		if client_data.name == "" {
			if !name_is_valid(message) do break
			client_data.name = strings.clone(message)
			add_client(client_data)
		} else {
			message_to_send := strings.trim_right(message, " \r")
			if message_to_send == "" do continue
			send_message(client_data.client_id, message_to_send)
		}
	}
	remove_client(client_data.client_id)
	net.close(client_data.socket)
}

receive_message :: proc(socket: net.TCP_Socket, buffer: []byte) -> (message: string, done: bool) {
	bytes_received := 0
	loop: for {
		n, recv_error := net.recv_tcp(net.TCP_Socket(socket), buffer[bytes_received:])
		if n == 0 {
			return "", true
		}
		bytes_received += n
		last_character := buffer[bytes_received - 1]
		switch {
		case last_character == '\n':
			bytes_received -= 1
			break loop
		case recv_error == net.TCP_Recv_Error.Timeout:
			continue
		case recv_error != nil:
			log.errorf("Failed to receive message: %v", recv_error)
			return "", true
		}
	}
	return string(buffer[:bytes_received]), false
}

name_is_valid :: proc(name: string) -> (is_valid: bool) {
	for c in name {
		if !(('a' <= c && c <= 'z') || ('A' <= c && c <= 'Z') || ('0' <= c && c <= '9')) {
			return false
		}
	}
	return true
}

add_client :: proc(client_data: ^ClientData) {
	sync.mutex_lock(&clients_mutex)
	new_user_buffer: [dynamic]u8
	append(
		&new_user_buffer,
		strings.concatenate({"* ", client_data.name, " has entered the room\n"}),
	)
	contains_buffer: [dynamic]u8
	append(&contains_buffer, "* The room contains: ")
	i := 0
	for client_id, client in client_map {
		append(&contains_buffer, client.name)
		if i < len(client_map) - 1 {
			append(&contains_buffer, ", ")
		}
		net.send_tcp(client.socket, new_user_buffer[:])
		i += 1
	}
	append(&contains_buffer, "\n")
	net.send_tcp(client_data.socket, contains_buffer[:])
	client_map[client_data.client_id] = client_data
	sync.mutex_unlock(&clients_mutex)
}

remove_client :: proc(client_id: i64) {
	if client_id not_in client_map do return
	sync.mutex_lock(&clients_mutex)
	client_name := strings.clone(client_map[client_id].name)
	delete_key(&client_map, client_id)
	buffer: [dynamic]u8
	append(&buffer, strings.concatenate({"* ", client_name, " has left the room\n"}))
	for client_id, client in client_map {
		net.send_tcp(client.socket, buffer[:])
	}
	sync.mutex_unlock(&clients_mutex)
}

send_message :: proc(sender_client_id: i64, message: string) {
	if sender_client_id not_in client_map do return
	sync.mutex_lock(&clients_mutex)
	sender_name := client_map[sender_client_id].name
	buffer: [dynamic]u8
	append(&buffer, strings.concatenate({"[", sender_name, "] ", message, "\n"}))
	for client_id, client in client_map {
		if sender_client_id == client_id do continue
		b, err := net.send_tcp(client.socket, buffer[:])
		if err != nil do log.error(err)
	}
	sync.mutex_unlock(&clients_mutex)
}
