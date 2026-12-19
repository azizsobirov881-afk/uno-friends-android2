package com.unofriends.lan

import android.content.Context
import android.net.nsd.NsdManager
import android.net.nsd.NsdServiceInfo
import android.net.wifi.WifiManager
import com.getcapacitor.JSArray
import com.getcapacitor.JSObject
import com.getcapacitor.Plugin
import com.getcapacitor.PluginCall
import com.getcapacitor.PluginMethod
import com.getcapacitor.annotation.CapacitorPlugin
import java.net.Inet4Address
import java.net.InetSocketAddress
import java.net.NetworkInterface
import java.net.URI
import java.util.Collections
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import org.java_websocket.WebSocket
import org.java_websocket.client.WebSocketClient
import org.java_websocket.handshake.ClientHandshake
import org.java_websocket.handshake.ServerHandshake
import org.java_websocket.server.WebSocketServer

@CapacitorPlugin(name = "UnoLan")
class UnoLanPlugin : Plugin() {
    private val serviceType = "_unofriends._tcp."
    private var server: LanWebSocketServer? = null
    private var client: LanWebSocketClient? = null
    private var nsdManager: NsdManager? = null
    private var registrationListener: NsdManager.RegistrationListener? = null
    private var serviceName = "UNO FRIENDS"

    override fun load() {
        nsdManager = context.getSystemService(Context.NSD_SERVICE) as NsdManager
    }

    @PluginMethod
    fun startServer(call: PluginCall) {
        val port = call.getInt("port", 47777) ?: 47777
        val roomCode = call.getString("roomCode") ?: "LOCAL"
        val roomName = call.getString("roomName") ?: "UNO FRIENDS"
        stopServerInternal()
        server = LanWebSocketServer(port, roomCode) { socket, message ->
            val clientId = socket.getAttachment<String>() ?: UUID.randomUUID().toString().also { socket.setAttachment(it) }
            emitMessage(clientId, message)
        }.apply { start() }
        registerService(roomName, port)
        val result = JSObject()
        result.put("ok", true)
        result.put("roomCode", roomCode)
        result.put("host", localIp())
        result.put("port", port)
        call.resolve(result)
    }

    @PluginMethod
    fun stopServer(call: PluginCall) {
        stopServerInternal()
        disconnectInternal()
        call.resolve(JSObject().put("ok", true))
    }

    @PluginMethod
    fun send(call: PluginCall) {
        val clientId = call.getString("clientId") ?: return call.reject("clientId is required")
        val payload = call.getString("payload") ?: return call.reject("payload is required")
        val socket = server?.connections?.find { it.getAttachment<String>() == clientId }
        socket?.send(payload)
        call.resolve(JSObject().put("ok", socket != null))
    }

    @PluginMethod
    fun broadcast(call: PluginCall) {
        val payload = call.getString("payload") ?: return call.reject("payload is required")
        server?.broadcast(payload)
        call.resolve(JSObject().put("ok", true))
    }

    @PluginMethod
    fun getLocalIp(call: PluginCall) {
        call.resolve(JSObject().put("ip", localIp()))
    }

    @PluginMethod
    fun discover(call: PluginCall) {
        val manager = nsdManager ?: return call.reject("NSD unavailable")
        val discovered = Collections.synchronizedList(mutableListOf<NsdServiceInfo>())
        val latch = CountDownLatch(1)
        val listener = object : NsdManager.DiscoveryListener {
            override fun onDiscoveryStarted(serviceType: String) = Unit
            override fun onDiscoveryStopped(serviceType: String) = latch.countDown()
            override fun onServiceFound(service: NsdServiceInfo) {
                discovered.add(service)
                manager.resolveService(service, object : NsdManager.ResolveListener {
                    override fun onResolveFailed(serviceInfo: NsdServiceInfo, errorCode: Int) = Unit
                    override fun onServiceResolved(serviceInfo: NsdServiceInfo) {
                        synchronized(discovered) {
                            val idx = discovered.indexOfFirst { it.serviceName == serviceInfo.serviceName }
                            if (idx >= 0) discovered[idx] = serviceInfo else discovered.add(serviceInfo)
                        }
                    }
                })
            }
            override fun onServiceLost(service: NsdServiceInfo) {
                discovered.removeAll { it.serviceName == service.serviceName }
            }
            override fun onStartDiscoveryFailed(serviceType: String, errorCode: Int) = latch.countDown()
            override fun onStopDiscoveryFailed(serviceType: String, errorCode: Int) = latch.countDown()
        }
        manager.discoverServices(serviceType, NsdManager.PROTOCOL_DNS_SD, listener)
        latch.await(2500, TimeUnit.MILLISECONDS)
        try { manager.stopServiceDiscovery(listener) } catch (_: Exception) { latch.countDown(); latch.await(500, TimeUnit.MILLISECONDS) }
        val services = JSArray()
        synchronized(discovered) {
            for (info in discovered) {
                val host = info.host?.hostAddress ?: continue
                val parts = info.serviceName.split("-")
                val item = JSObject()
                item.put("roomCode", parts.getOrNull(1) ?: info.serviceName.takeLast(6))
                item.put("name", parts.drop(2).joinToString("-").ifBlank { info.serviceName })
                item.put("host", host)
                item.put("port", info.port)
                item.put("players", 1)
                item.put("maxPlayers", 15)
                item.put("hasPassword", false)
                services.put(item)
            }
        }
        call.resolve(JSObject().put("services", services))
    }

    @PluginMethod
    fun connect(call: PluginCall) {
        val host = call.getString("host") ?: return call.reject("host is required")
        val port = call.getInt("port", 47777) ?: 47777
        disconnectInternal()
        client = LanWebSocketClient(URI("ws://$host:$port"), "local-client") { payload ->
            emitMessage("local-client", payload)
        }.apply {
            onOpen = { call.resolve(JSObject().put("ok", true).put("clientId", "local-client")) }
            onError = { _, ex -> call.reject(ex?.message ?: "CONNECTION FAILED") }
            connect()
        }
    }

    @PluginMethod
    fun disconnect(call: PluginCall) {
        disconnectInternal()
        call.resolve(JSObject().put("ok", true))
    }

    private fun registerService(roomName: String, port: Int) {
        val manager = nsdManager ?: return
        val code = (100000..999999).random().toString()
        val info = NsdServiceInfo().apply {
            serviceName = "UNO-$code-$roomName"
            serviceType = serviceType
            setPort(port)
        }
        registrationListener = object : NsdManager.RegistrationListener {
            override fun onRegistrationFailed(serviceInfo: NsdServiceInfo, errorCode: Int) = Unit
            override fun onUnregistrationFailed(serviceInfo: NsdServiceInfo, errorCode: Int) = Unit
            override fun onServiceRegistered(serviceInfo: NsdServiceInfo) { serviceName = serviceInfo.serviceName }
            override fun onServiceUnregistered(serviceInfo: NsdServiceInfo) = Unit
        }
        manager.registerService(info, NsdManager.PROTOCOL_DNS_SD, registrationListener)
    }

    private fun stopServerInternal() {
        registrationListener?.let { try { nsdManager?.unregisterService(it) } catch (_: Exception) {} }
        registrationListener = null
        try { server?.stop(500) } catch (_: Exception) {}
        server = null
    }

    private fun disconnectInternal() {
        try { client?.close() } catch (_: Exception) {}
        client = null
    }

    private fun emitMessage(clientId: String, payload: String) {
        val event = JSObject()
        event.put("clientId", clientId)
        event.put("payload", payload)
        notifyListeners("UnoLanMessage", event)
    }

    private fun localIp(): String {
        val interfaces = NetworkInterface.getNetworkInterfaces() ?: return "127.0.0.1"
        for (network in interfaces.toList()) {
            if (!network.isUp || network.isLoopback) continue
            for (address in network.inetAddresses.toList()) {
                if (address is Inet4Address && address.isSiteLocalAddress) return address.hostAddress ?: "127.0.0.1"
            }
        }
        val wifi = context.applicationContext.getSystemService(Context.WIFI_SERVICE) as? WifiManager
        val ip = wifi?.connectionInfo?.ipAddress ?: return "127.0.0.1"
        return String.format("%d.%d.%d.%d", ip and 0xff, ip shr 8 and 0xff, ip shr 16 and 0xff, ip shr 24 and 0xff)
    }
}

private class LanWebSocketServer(
    port: Int,
    private val roomCode: String,
    private val onMessage: (WebSocket, String) -> Unit
) : WebSocketServer(InetSocketAddress(port)) {
    override fun onOpen(conn: WebSocket, handshake: ClientHandshake) {
        if (conn.getAttachment<String>() == null) conn.setAttachment(UUID.randomUUID().toString())
        conn.send("{\"kind\":\"room\",\"roomCode\":\"$roomCode\"}")
    }
    override fun onClose(conn: WebSocket, code: Int, reason: String, remote: Boolean) = Unit
    override fun onMessage(conn: WebSocket, message: String) = onMessage(conn, message)
    override fun onError(conn: WebSocket?, ex: Exception) = Unit
    override fun onStart() = Unit
}

private class LanWebSocketClient(
    serverUri: URI,
    val clientId: String,
    private val onPayload: (String) -> Unit
) : WebSocketClient(serverUri) {
    var onOpen: (() -> Unit)? = null
    var onError: ((Exception?) -> Unit)? = null
    override fun onOpen(handshake: ServerHandshake) { onOpen?.invoke() }
    override fun onMessage(message: String) { onPayload(message) }
    override fun onClose(code: Int, reason: String, remote: Boolean) = Unit
    override fun onError(ex: Exception) { onError?.invoke(ex) }
}
