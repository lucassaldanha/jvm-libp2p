package io.libp2p.transport.quic

import io.libp2p.core.Connection
import io.libp2p.core.ConnectionHandler
import io.libp2p.core.PeerId
import io.libp2p.core.crypto.KeyType
import io.libp2p.core.crypto.PrivKey
import io.libp2p.core.crypto.generateKeyPair
import io.libp2p.core.multiformats.Multiaddr
import io.libp2p.core.multistream.ProtocolBinding
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.util.Random
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit

/**
 * Regression tests for Ed25519 QUIC certificates.
 *
 * Netty's BoringSSL certificate callback selects our key material from a JDK `KeyManager` by key
 * type, and the types it asks for by default only cover RSA and EC. A JDK `KeyManager` files an
 * Ed25519 entry under "EdDSA", so a [QuicTransport.Ed25519] listener found no key material and
 * failed every inbound handshake with CERT_CB_ERROR, sending nothing back and leaving the dialer to
 * time out; an Ed25519 dialer sent an empty certificate instead. On top of that,
 * BoringSSL omits `ed25519` from its default signature algorithms, so even once the certificate was
 * selected neither side would agree to use it.
 *
 * All four listener/dialer combinations are exercised because the two sides fail differently, and
 * because the mixed cases are what an Ed25519-certificate peer from another libp2p implementation
 * looks like to us.
 */
class QuicEd25519CertificateTest {

    private fun randomPort(): Int = Random().nextInt(20_000) + 10_000

    private class CapturingConnectionHandler : ConnectionHandler {
        val connectionFuture = CompletableFuture<Connection>()
        override fun handleConnection(conn: Connection) {
            connectionFuture.complete(conn)
        }
    }

    @Test
    fun `ed25519 listener accepts an ecdsa dialer`() {
        runListenAndDial(QuicTransport::Ed25519, QuicTransport::ECDSA)
    }

    @Test
    fun `ecdsa listener accepts an ed25519 dialer`() {
        runListenAndDial(QuicTransport::ECDSA, QuicTransport::Ed25519)
    }

    @Test
    fun `ed25519 listener accepts an ed25519 dialer`() {
        runListenAndDial(QuicTransport::Ed25519, QuicTransport::Ed25519)
    }

    @Test
    fun `ecdsa listener accepts an ecdsa dialer`() {
        runListenAndDial(QuicTransport::ECDSA, QuicTransport::ECDSA)
    }

    private fun runListenAndDial(
        listenerFactory: (PrivKey, List<ProtocolBinding<*>>) -> QuicTransport,
        dialerFactory: (PrivKey, List<ProtocolBinding<*>>) -> QuicTransport
    ) {
        val listenerKey = generateKeyPair(KeyType.ED25519).first
        val dialerKey = generateKeyPair(KeyType.ED25519).first

        val listener = listenerFactory(listenerKey, listOf())
        val dialer = dialerFactory(dialerKey, listOf())
        listener.initialize()
        dialer.initialize()

        val inbound = CapturingConnectionHandler()
        try {
            val listenAddr = Multiaddr("/ip4/127.0.0.1/udp/${randomPort()}/quic-v1")
            listener.listen(listenAddr, inbound, null).get(5, TimeUnit.SECONDS)

            val dialAddr = listenAddr.withP2P(PeerId.fromPubKey(listenerKey.publicKey()))
            val clientConnection = dialer.dial(dialAddr, { _ -> }, null)
                .get(15, TimeUnit.SECONDS)

            assertThat(clientConnection.secureSession().remoteId)
                .isEqualTo(PeerId.fromPubKey(listenerKey.publicKey()))

            val serverConnection = inbound.connectionFuture.get(10, TimeUnit.SECONDS)
            assertThat(serverConnection.secureSession().remoteId)
                .isEqualTo(PeerId.fromPubKey(dialerKey.publicKey()))
        } finally {
            dialer.close().get(5, TimeUnit.SECONDS)
            listener.close().get(5, TimeUnit.SECONDS)
        }
    }
}
