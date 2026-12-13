package mcpserver

import (
	"bytes"
	"testing"
)

func TestCleanLogsStripsANSIAndTqdm(t *testing.T) {
	raw := "\x1b[32mStarting\x1b[0m\r\n" +
		"10%|#         |\r50%|#####     |\r100%|##########|\n" +
		"\x1b]0;WindowTitle\x07Done\n"

	got := CleanLogs(raw)
	want := "Starting\n100%|##########|\nDone\n"
	if got != want {
		t.Fatalf("CleanLogs mismatch:\ngot:  %q\nwant: %q", got, want)
	}
}

func TestBuildMagicPacket(t *testing.T) {
	pkt, err := BuildMagicPacket("aa:bb:cc:dd:ee:ff")
	if err != nil {
		t.Fatalf("BuildMagicPacket: %v", err)
	}
	if len(pkt) != 102 {
		t.Fatalf("expected 102 bytes, got %d", len(pkt))
	}
	if !bytes.Equal(pkt[:6], []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff}) {
		t.Fatalf("expected 6 0xff header bytes")
	}
	mac := []byte{0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff}
	for i := 1; i <= 16; i++ {
		if !bytes.Equal(pkt[i*6:(i+1)*6], mac) {
			t.Fatalf("mismatch in magic packet repetition %d", i)
		}
	}
	if _, err := BuildMagicPacket("not-a-mac"); err == nil {
		t.Fatal("expected error for invalid MAC")
	}
}
