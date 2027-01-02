//go:build linux

// Portwatch counts the TCP connections that somebody tries to open over a network
// interface: all of them, and one by one those to one port. It sees packets, so it also
// counts tries that nobody answers. It uses only the standard library, and sends nothing.
//
//	portwatch <interface> <port>
//
// On SIGTERM it writes the totals and ends.
package main

import (
	"encoding/binary"
	"fmt"
	"net"
	"net/netip"
	"os"
	"os/signal"
	"strconv"
	"syscall"
)

const (
	allProtocols  = 0x0300 // ETH_P_ALL in the order of the network
	solPacket     = 263
	addMembership = 1
	promiscuous   = 1
	ethernet      = 14 // bytes of its header
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	if len(os.Args) != 3 {
		return fmt.Errorf("usage: %s <interface> <port>", os.Args[0])
	}
	port, err := strconv.ParseUint(os.Args[2], 10, 16)
	if err != nil {
		return err
	}
	link, err := net.InterfaceByName(os.Args[1])
	if err != nil {
		return err
	}
	fd, err := syscall.Socket(syscall.AF_PACKET, syscall.SOCK_RAW, allProtocols)
	if err != nil {
		return fmt.Errorf("packet socket: %w", err)
	}
	if err := syscall.Bind(fd, &syscall.SockaddrLinklayer{Protocol: allProtocols, Ifindex: link.Index}); err != nil {
		return fmt.Errorf("bind to %s: %w", link.Name, err)
	}
	// Without this it sees only what is for the host, and not what containers say to each other.
	member := make([]byte, 16) // struct packet_mreq
	binary.NativeEndian.PutUint32(member, uint32(link.Index))
	binary.NativeEndian.PutUint16(member[4:], promiscuous)
	if err := syscall.SetsockoptString(fd, solPacket, addMembership, string(member)); err != nil {
		return fmt.Errorf("see all packets of %s: %w", link.Name, err)
	}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
	opened := make(chan netip.AddrPort, 1024)
	failed := make(chan error, 1)
	go func() {
		packet := make([]byte, 2048)
		for {
			n, _, err := syscall.Recvfrom(fd, packet, 0)
			if err == syscall.EINTR {
				continue
			}
			if err != nil {
				failed <- err
				return
			}
			if from, to, ok := opens(packet[:n]); ok {
				if uint64(to.Port()) == port {
					fmt.Printf("try from %s to %s\n", from, to)
				}
				opened <- to
			}
		}
	}()
	fmt.Printf("watching %s for port %d\n", link.Name, port)
	all, wanted := 0, 0
	for {
		select {
		case to := <-opened:
			all++
			if uint64(to.Port()) == port {
				wanted++
			}
		case err := <-failed:
			return fmt.Errorf("read packets: %w", err)
		case <-stop:
			fmt.Printf("total: %d connections were tried, %d to port %d\n", all, wanted, port)
			return nil
		}
	}
}

// opens reports whether a packet asks for a new TCP connection: SYN without ACK.
func opens(packet []byte) (from netip.Addr, to netip.AddrPort, ok bool) {
	if len(packet) < ethernet {
		return from, to, false
	}
	kind, ip := binary.BigEndian.Uint16(packet[12:]), packet[ethernet:]
	var tcp []byte
	var dest netip.Addr
	switch {
	case kind == syscall.ETH_P_IP && len(ip) >= 20:
		header := int(ip[0]&15) * 4
		if ip[9] != syscall.IPPROTO_TCP || binary.BigEndian.Uint16(ip[6:])&0x1fff != 0 || len(ip) < header {
			return from, to, false
		}
		from, dest, tcp = netip.AddrFrom4([4]byte(ip[12:16])), netip.AddrFrom4([4]byte(ip[16:20])), ip[header:]
	case kind == syscall.ETH_P_IPV6 && len(ip) >= 40:
		if ip[6] != syscall.IPPROTO_TCP {
			return from, to, false
		}
		from, dest, tcp = netip.AddrFrom16([16]byte(ip[8:24])), netip.AddrFrom16([16]byte(ip[24:40])), ip[40:]
	}
	const syn, ack = 2, 16
	if len(tcp) < 14 || tcp[13]&(syn|ack) != syn {
		return from, to, false
	}
	return from, netip.AddrPortFrom(dest, binary.BigEndian.Uint16(tcp[2:])), true
}
