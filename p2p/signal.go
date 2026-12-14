package p2p

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"regexp"
	"strings"

	"github.com/pion/ice/v4"
)

const (
	MaxSignalSize = 16 << 10
	maxCandidates = 32
	offerType     = "turntf_p2p_offer"
	answerType    = "turntf_p2p_answer"
)

var sessionID = regexp.MustCompile(`^[0-9a-f]{32}$`)

type signal struct {
	Type       string   `json:"type"`
	Version    int      `json:"version"`
	ID         string   `json:"id"`
	Ufrag      string   `json:"ufrag"`
	Pwd        string   `json:"pwd"`
	Candidates []string `json:"candidates"`
	Cert       string   `json:"cert"`
}

// 逐个消费字段，避免 encoding/json 默认忽略大小写、接受同名字段覆盖。
func decodeOffer(data []byte) (signal, error) {
	var s signal
	if len(data) > MaxSignalSize {
		return s, errors.New("p2p: offer exceeds 16 KiB")
	}
	fields := map[string]any{
		"type": &s.Type, "version": &s.Version, "id": &s.ID,
		"ufrag": &s.Ufrag, "pwd": &s.Pwd, "candidates": &s.Candidates, "cert": &s.Cert,
	}
	d := json.NewDecoder(bytes.NewReader(data))
	if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
		return s, errors.New("p2p: expected offer object")
	}
	for d.More() {
		tok, err := d.Token()
		name, ok := tok.(string)
		if err != nil || !ok || fields[name] == nil || d.Decode(fields[name]) != nil {
			return s, errors.New("p2p: invalid, duplicate or unknown offer field")
		}
		delete(fields, name)
	}
	if tok, err := d.Token(); err != nil || tok != json.Delim('}') || len(fields) != 0 {
		return s, errors.New("p2p: incomplete offer")
	}
	if _, err := d.Token(); err != io.EOF {
		return s, errors.New("p2p: trailing offer data")
	}
	if s.Type != offerType || s.Version != 1 || !sessionID.MatchString(s.ID) {
		return s, errors.New("p2p: invalid offer type, version or id")
	}
	if !validCredential(s.Ufrag) || !validCredential(s.Pwd) {
		return s, errors.New("p2p: invalid ICE credentials")
	}
	if len(s.Candidates) == 0 || len(s.Candidates) > maxCandidates {
		return s, errors.New("p2p: expected 1..32 candidates")
	}
	return s, nil
}

func validCredential(s string) bool {
	if len(s) == 0 || len(s) > 256 {
		return false
	}
	for _, r := range s {
		if r < '!' || r > '~' || r == ':' {
			return false
		}
	}
	return true
}

func (cfg Config) allowIP(ip net.IP) bool {
	return ip.IsGlobalUnicast() || (cfg.AllowLoopback && ip.IsLoopback())
}

func (cfg Config) parseCandidate(raw string) (ice.Candidate, error) {
	// Pion 会去掉 candidate: 和 IPv6 zone，且能接受 udp4 等扩展，先检查原文。
	f := strings.Split(raw, " ")
	if len(f) < 8 || f[0] == "" || strings.HasPrefix(raw, "candidate:") ||
		!strings.EqualFold(f[2], "udp") || !cfg.allowIP(net.ParseIP(f[4])) ||
		strings.ContainsAny(raw, "\r\n\t\x00") {
		return nil, errors.New("invalid ICE candidate format or address")
	}
	c, err := ice.UnmarshalCandidate(raw)
	if err != nil || c.Component() != 1 || !c.NetworkType().IsUDP() || c.Port() < 1 || c.Port() > 65535 ||
		(c.Type() != ice.CandidateTypeHost && c.Type() != ice.CandidateTypeServerReflexive) {
		return nil, errors.New("expected component 1 UDP host or srflx candidate")
	}
	// srflx 的 raddr 仅为元数据，可以是 RFC 8839 隐私占位地址，不能用于拨号。
	if r := c.RelatedAddress(); r != nil && r.Address != "" {
		ip := net.ParseIP(r.Address)
		if (!ip.IsUnspecified() && !cfg.allowIP(ip)) || r.Port < 1 || r.Port > 65535 {
			return nil, errors.New("invalid related address")
		}
	}
	return c, nil
}

func (cfg Config) parseOffer(data []byte) (signal, []ice.Candidate, []byte, error) {
	s, err := decodeOffer(data)
	if err != nil {
		return s, nil, nil, err
	}
	der, err := base64.StdEncoding.Strict().DecodeString(s.Cert)
	if err != nil || strings.ContainsAny(s.Cert, "\r\n") || !validLeaf(der) {
		return s, nil, nil, errors.New("p2p: expected one base64 DER self-signed P-256 client leaf")
	}
	remote := make([]ice.Candidate, len(s.Candidates))
	for i, raw := range s.Candidates {
		remote[i], err = cfg.parseCandidate(raw)
		if err != nil {
			return s, nil, nil, fmt.Errorf("p2p: candidate %d: %w", i, err)
		}
	}
	return s, remote, der, nil
}
