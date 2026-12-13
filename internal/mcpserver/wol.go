package mcpserver

import (
	"fmt"
	"net"
	"strings"
)

// BuildMagicPacket constructs a 102-byte Wake-on-LAN magic packet for macAddr.
func BuildMagicPacket(macAddr string) ([]byte, error) {
	mac, err := net.ParseMAC(strings.TrimSpace(macAddr))
	if err != nil {
		return nil, fmt.Errorf("invalid MAC address %q: %w", macAddr, err)
	}
	if len(mac) != 6 {
		return nil, fmt.Errorf("expected 6-byte MAC address, got %d bytes", len(mac))
	}

	pkt := make([]byte, 102)
	for i := 0; i < 6; i++ {
		pkt[i] = 0xff
	}
	for i := 1; i <= 16; i++ {
		copy(pkt[i*6:(i+1)*6], mac)
	}
	return pkt, nil
}

// SendMagicPacket broadcasts a Wake-on-LAN UDP magic packet to wake PC 2.
func SendMagicPacket(macAddr, broadcastAddr string) error {
	pkt, err := BuildMagicPacket(macAddr)
	if err != nil {
		return err
	}
	if strings.TrimSpace(broadcastAddr) == "" {
		broadcastAddr = "255.255.255.255:9"
	} else if !strings.Contains(broadcastAddr, ":") {
		broadcastAddr = broadcastAddr + ":9"
	}

	raddr, err := net.ResolveUDPAddr("udp4", broadcastAddr)
	if err != nil {
		return fmt.Errorf("resolve broadcast address %q: %w", broadcastAddr, err)
	}
	conn, err := net.DialUDP("udp4", nil, raddr)
	if err != nil {
		return fmt.Errorf("dial UDP broadcast: %w", err)
	}
	defer conn.Close()

	n, err := conn.Write(pkt)
	if err != nil {
		return fmt.Errorf("send magic packet: %w", err)
	}
	if n != len(pkt) {
		return fmt.Errorf("short magic packet write: %d/%d", n, len(pkt))
	}
	return nil
}
