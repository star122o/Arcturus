package network

import java.net.DatagramSocket
import java.net.Inet4Address
import java.net.InetAddress
import java.net.InetSocketAddress
import org.jupnp.UpnpService
import org.jupnp.UpnpServiceImpl
import org.jupnp.support.igd.PortMappingListener
import org.jupnp.support.model.PortMapping

internal class UpnpPortMapper(
    private val port: Int,
    private val bindHost: String,
    private val internalAddressOverride: String?,
) : AutoCloseable {
    @Volatile private var service: UpnpService? = null

    @Synchronized
    fun start() {
        check(service == null) { "UPnP port mapper has already been started" }
        require(port in 1..65535) { "Invalid UPnP port: $port" }

        val internalAddr = resolveInternalAddress()
        val mapping = PortMapping(port, internalAddr, PortMapping.Protocol.TCP, "Arcturus")

        val upnp = UpnpServiceImpl()
        upnp.registry.addListener(PortMappingListener(mapping))

        service = upnp
    }

    private fun resolveInternalAddress(): String {
        val override = internalAddressOverride?.trim()

        if (!override.isNullOrEmpty()) return requireUsableIpv4(override)
        if (bindHost != "0.0.0.0" && bindHost != "*") return requireUsableIpv4(bindHost)

        DatagramSocket().use { socket ->
            socket.connect(InetSocketAddress("1.1.1.1", 53))
            return requireUsableIpv4(
                socket.localAddress.hostAddress ?: error("Could not determine local IPv4 address"),
            )
        }
    }

    private fun requireUsableIpv4(host: String): String {
        val addr = InetAddress.getByName(host)

        require(addr is Inet4Address) { "UPnP requires an IPv4 internal address: $host" }

        require(
            !addr.isAnyLocalAddress && !addr.isLoopbackAddress && !addr.isMulticastAddress,
        ) {
            "Invalid UPnP internal access: $host"
        }

        return addr.hostAddress
    }

    @Synchronized
    override fun close() {
        val current = service
        service = null

        current?.shutdown()
    }
}
