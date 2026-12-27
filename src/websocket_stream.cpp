/*

Copyright (c) 2020-2021, Arvid Norberg
Copyright (c) 2020-2021, Paul-Louis Ageneau
Copyright (c) 2021, Alden Torres
All rights reserved.

You may use, distribute and modify this code under the terms of the BSD license,
see LICENSE file.
*/

#include "libtorrent/config.hpp" // for TORRENT_USE_RTC

#if TORRENT_USE_RTC

#include "libtorrent/aux_/websocket_stream.hpp"
#include "libtorrent/aux_/debug.hpp"
#include "libtorrent/error.hpp"
#include "libtorrent/io_context.hpp"
#include "libtorrent/time.hpp"
#include "libtorrent/aux_/parse_url.hpp"
#include "libtorrent/aux_/random.hpp"
#include "libtorrent/aux_/string_util.hpp" // for is_i2p_url
#include "libtorrent/error_code.hpp"

#include "libtorrent/aux_/disable_warnings_push.hpp"
#include <boost/asio/connect.hpp>
#include "libtorrent/aux_/disable_warnings_pop.hpp"

#include <algorithm>
#include <cstdio>
#include <tuple>
#include <type_traits>

namespace libtorrent::aux {

constexpr seconds WEBSOCKET_KEEPALIVE_PERIOD(10);

namespace http = boost::beast::http;
namespace error = boost::asio::error;
using namespace std::placeholders;

namespace {

using transport_connect_handler = std::function<void(error_code const&)>;

websocket_socket_type make_websocket_transport(
	io_context& ios, std::shared_ptr<ssl::context> const& ssl_context, bool const use_ssl)
{
#if TORRENT_USE_SSL
	if (use_ssl)
		return websocket_socket_type(ssl_stream<tcp::socket>(ios, *ssl_context));
#else
	TORRENT_UNUSED(ssl_context);
	TORRENT_UNUSED(use_ssl);
#endif
	return websocket_socket_type(tcp::socket(ios));
}

// Transport-specific connection setup stays below the Beast WebSocket layer.
// This is the extension point for additional transports such as SOCKS5 and
// HTTP CONNECT; the current implementation deliberately supports direct TCP
// and TLS over TCP only.
void async_connect_websocket_transport(io_context& ios,
	websocket_socket_type& socket,
	tcp::endpoint const& endpoint,
	std::string const& hostname,
	transport_connect_handler handler)
{
	std::visit(
		[&](auto& transport) {
			using transport_type = std::decay_t<decltype(transport)>;
#if TORRENT_USE_SSL
			if constexpr (std::is_same_v<transport_type, ssl_stream<tcp::socket>>)
			{
				error_code ec;
				transport.set_host_name(hostname, ec);
				if (!ec)
					transport.set_verify_callback(ssl::host_name_verification(hostname), ec);
				if (ec)
				{
					post(ios, std::bind(std::move(handler), ec));
					return;
				}
			}
#else
			TORRENT_UNUSED(ios);
			TORRENT_UNUSED(hostname);
#endif
			transport.async_connect(endpoint, std::move(handler));
		},
		socket.var());
}

} // anonymous namespace

websocket_stream::websocket_stream(
	io_context& ios, resolver_interface& resolver, std::shared_ptr<ssl::context> ssl_ctx)
	: m_io_service(ios)
	, m_resolver(resolver)
	, m_ssl_context(std::move(ssl_ctx))
	, m_open(false)
	, m_keepalive_timer(ios)
{

}

void websocket_stream::close()
{
	if (auto handler = std::exchange(m_connect_handler, nullptr))
		post(m_io_service, std::bind(std::move(handler), error::operation_aborted));

	m_keepalive_timer.cancel();
	m_open = false;

	// beast's closing handshake can deadlock with an outstanding read, and
	// would make shutdown depend on the tracker responding
	error_code ec;
	if (m_stream)
		m_stream->next_layer().lowest_layer().close(ec);
}

close_reason_t websocket_stream::get_close_reason()
{
	return close_reason_t::none;
}

void websocket_stream::set_user_agent(std::string user_agent)
{
	m_user_agent = std::move(user_agent);
}

void websocket_stream::do_connect(std::string url)
{
	if (m_open)
	{
		if (auto handler = std::exchange(m_connect_handler, nullptr))
			post(m_io_service, std::bind(std::move(handler), error::already_connected));
		return;
	}

	m_url = std::move(url);

	error_code ec;
	auto [protocol, _ignored, hostname, port, target] = parse_url_components(m_url, ec);
	TORRENT_UNUSED(_ignored);
	if (ec)
	{
		if (auto handler = std::exchange(m_connect_handler, nullptr))
			post(m_io_service, std::bind(std::move(handler), ec));
		return;
	}

#if TORRENT_USE_I2P
	// i2p destinations must not be looked up via DNS
	if (is_i2p_url(m_url))
	{
		if (auto handler = std::exchange(m_connect_handler, nullptr))
			post(m_io_service,
				std::bind(std::move(handler), error_code(errors::unsupported_url_protocol)));
		return;
	}
#endif

	if (protocol != "ws" && protocol != "wss")
	{
		if (auto handler = std::exchange(m_connect_handler, nullptr))
			post(m_io_service, std::bind(std::move(handler), error::no_protocol_option));
		return;
	}
#if !TORRENT_USE_SSL
	if (protocol == "wss")
#else
	if (protocol == "wss" && !m_ssl_context)
#endif
	{
		if (auto handler = std::exchange(m_connect_handler, nullptr))
			post(m_io_service, std::bind(std::move(handler), error::no_protocol_option));
		return;
	}

	if (port <= 0) port = protocol == "ws" ? 80 : 443;

	if (!target.empty()) m_target = std::move(target);
	else m_target = "/";

	do_resolve(hostname, std::uint16_t(port));
}

void websocket_stream::do_resolve(std::string hostname, std::uint16_t port)
{
	m_hostname = std::move(hostname);
	m_port = std::move(port);

	ADD_OUTSTANDING_ASYNC("websocket_stream::on_resolve");
	m_resolver.async_resolve(m_hostname
		, resolver_interface::abort_on_shutdown
		, std::bind(&websocket_stream::on_resolve, shared_from_this(), _1, _2));
}

void websocket_stream::on_resolve(error_code const& ec, std::vector<address> const& addresses)
{
	COMPLETE_ASYNC("websocket_stream::on_resolve");
	// close() can't cancel the lookup, but it clears the handler
	if (!m_connect_handler)
		return;

	if (ec)
	{
		post(m_io_service, std::bind(std::exchange(m_connect_handler, nullptr), ec));
		return;
	}

	TORRENT_ASSERT(!addresses.empty());

	std::vector<tcp::endpoint> endpoints;
	for (auto const& addr : addresses)
		endpoints.emplace_back(addr, m_port);

	do_tcp_connect(std::move(endpoints));
}

void websocket_stream::do_tcp_connect(std::vector<tcp::endpoint> endpoints)
{
	m_endpoints = std::move(endpoints);
	m_endpoint_index = 0;
	connect_endpoint();
}

void websocket_stream::connect_endpoint()
{
	if (!m_connect_handler)
		return;
	TORRENT_ASSERT(m_endpoint_index < m_endpoints.size());

	// Recreate the transport for each endpoint. This is particularly important
	// for TLS: a failed handshake leaves the SSL stream unsuitable for reuse.
	m_stream.reset();
	m_stream.emplace(
		make_websocket_transport(m_io_service, m_ssl_context, m_url.compare(0, 4, "wss:") == 0));

	ADD_OUTSTANDING_ASYNC("websocket_stream::on_tcp_connect");
#if defined TORRENT_BUILD_SIMULATOR
	if (m_hostname == "retry-tracker.test")
		std::printf("websocket retry: attempting endpoint %zu/%zu %s\\n"
			, m_endpoint_index + 1, m_endpoints.size()
			, m_endpoints[m_endpoint_index].address().to_string().c_str());
#endif
	async_connect_websocket_transport(m_io_service,
		m_stream->next_layer(),
		m_endpoints[m_endpoint_index],
		m_hostname,
		std::bind(&websocket_stream::on_tcp_connect, shared_from_this(), _1));
}

void websocket_stream::on_tcp_connect(error_code const& ec)
{
	COMPLETE_ASYNC("websocket_stream::on_tcp_connect");
#if defined TORRENT_BUILD_SIMULATOR
	if (m_hostname == "retry-tracker.test")
		std::printf("websocket retry: endpoint %zu/%zu completed: %s (%d)\\n"
			, m_endpoint_index + 1, m_endpoints.size(), ec.message().c_str(), ec.value());
#endif

	// close() clears the handler. Do not retry or start the WebSocket handshake
	// after the caller has cancelled connection establishment.
	if (!m_connect_handler)
		return;

	if (ec)
	{
		if (++m_endpoint_index < m_endpoints.size())
		{
			auto const self = shared_from_this();
			post(m_io_service, [self] {
				if (self->m_connect_handler)
					self->connect_endpoint();
			});
			return;
		}
		if (auto handler = std::exchange(m_connect_handler, nullptr))
			post(m_io_service, std::bind(std::move(handler), ec));
		return;
	}

	do_handshake();
}

void websocket_stream::do_handshake()
{
	auto user_agent_handler = [user_agent = m_user_agent](websocket::request_type& req)
		{
			if (!user_agent.empty()) req.set(http::field::user_agent, user_agent);
		};

	bool const is_ssl = m_url.compare(0, 4, "wss:") == 0;
	std::string host = m_hostname;
	if((!is_ssl && m_port != 80) || (is_ssl &&  m_port != 443))
		host += std::string(":") + std::to_string(m_port);

	ADD_OUTSTANDING_ASYNC("websocket_stream::on_handshake");
#if BOOST_VERSION >= 107000
	m_stream->set_option(websocket::stream_base::decorator(user_agent_handler));
	m_stream->async_handshake(
		host, m_target, std::bind(&websocket_stream::on_handshake, shared_from_this(), _1));
#else
	m_stream->async_handshake_ex(host,
		m_target,
		user_agent_handler,
		std::bind(&websocket_stream::on_handshake, shared_from_this(), _1));
#endif
}

void websocket_stream::on_handshake(error_code const& ec)
{
	COMPLETE_ASYNC("websocket_stream::on_handshake");
	auto handler = std::exchange(m_connect_handler, nullptr);
	if (ec)
	{
		if (handler) post(m_io_service, std::bind(std::move(handler), ec));
		return;
	}

	m_open = true;
	arm_keepalive();

	if (handler) post(m_io_service, std::bind(std::move(handler), ec));
	else close();
}

void websocket_stream::on_read(error_code ec, std::size_t bytes_read, read_handler handler)
{
	COMPLETE_ASYNC("websocket_stream::on_read");

	if (ec) m_open = false;

	post(m_io_service, std::bind(std::move(handler), ec, bytes_read));
}

void websocket_stream::on_write(error_code ec, std::size_t bytes_written, write_handler handler)
{
	COMPLETE_ASYNC("websocket_stream::on_write");

	if (ec)
		m_open = false;
	else if (m_open)
		arm_keepalive();

	post(m_io_service, std::bind(std::move(handler), ec, bytes_written));
}

void websocket_stream::on_keepalive(error_code ec)
{
	if (ec || !m_open) return;

	ADD_OUTSTANDING_ASYNC("websocket_stream::on_ping");
	m_stream->async_ping({}, std::bind(&websocket_stream::on_ping, shared_from_this(), _1));
}

void websocket_stream::on_ping(error_code ec)
{
	COMPLETE_ASYNC("websocket_stream::on_ping");

	if (ec || !m_open)
		return;

	arm_keepalive();
}

void websocket_stream::arm_keepalive()
{
	m_keepalive_timer.expires_after(WEBSOCKET_KEEPALIVE_PERIOD);
	m_keepalive_timer.async_wait(std::bind(&websocket_stream::on_keepalive, shared_from_this(), _1));
}

}

#endif // TORRENT_USE_RTC
