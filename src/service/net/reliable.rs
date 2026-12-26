//! Acknowledging Luanti's reliable packets at the proxy, for browsers on a reliable carrier.
//!
//! Luanti runs its own reliability on top of UDP: the server numbers each reliable packet, and
//! sends it again if the client has not acknowledged it within a timeout that follows the round
//! trip time. A browser's WebSocket is already reliable and ordered. Over a slow link the
//! acknowledgements come back late, the server decides packets were lost, and sends them
//! again. The copies queue up behind the originals on the very link that is too slow, and the
//! browser throws them away.
//!
//! The proxy sits beside the server, so it can acknowledge each reliable packet at once, as a
//! client on the same machine would. It then forwards the first copy of a packet and drops any
//! later copy, and drops the browser's own acknowledgement of a packet it has already acknowledged.
//! The server never sends a packet again, and the WebSocket's own delivery guarantee does the job.
//!
//! This is only correct when the browser's link is reliable. Do not use it with WebTransport,
//! whose datagrams can be lost.
//!
//! A packet is: protocol id (4 bytes, 4f 45 74 03), sender peer id (u16), channel (u8), then a
//! type byte. Type 0 is a control packet (its next byte is 0 for an acknowledgement, 1 for
//! "your peer id is ..."), type 3 is a reliable packet followed by its u16 sequence number.
//! All numbers are big endian.

const PROTOCOL_ID: [u8; 4] = [0x4f, 0x45, 0x74, 0x03];
const HEADER: usize = 7;
const CHANNELS: usize = 3;

/// How many sequence numbers each channel remembers. Luanti keeps at most a few hundred
/// reliable packets in flight, so this is more than enough.
const REMEMBER: usize = 4096;
const EMPTY: u32 = u32::MAX;

pub struct Filter {
    /// The client's peer id, once the server has told it. Until then nothing is acknowledged.
    peer: u16,
    /// For each channel, the sequence numbers acknowledged lately, indexed by number % REMEMBER.
    seen: [Vec<u32>; CHANNELS],
}

impl Default for Filter {
    fn default() -> Self {
        Self { peer: 0, seen: std::array::from_fn(|_| vec![EMPTY; REMEMBER]) }
    }
}

fn is_luanti(d: &[u8]) -> bool {
    d.len() > HEADER && d[..4] == PROTOCOL_ID && (d[6] as usize) < CHANNELS
}

impl Filter {
    /// A datagram from the server. Returns whether to pass it on to the browser, and an
    /// acknowledgement to send back to the server.
    pub fn from_server(&mut self, d: &[u8]) -> (bool, Option<[u8; 11]>) {
        // header, type 3, sequence number, and at least one byte of packet
        if !is_luanti(d) || d.len() < HEADER + 4 || d[HEADER] != 3 {
            return (true, None);
        }
        let ch = d[6] as usize;
        let seq = u16::from_be_bytes([d[8], d[9]]);
        // The server's first reliable packet carries the client's peer id.
        if d.len() >= HEADER + 7 && d[10] == 0 && d[11] == 1 {
            self.peer = u16::from_be_bytes([d[12], d[13]]);
        }
        if self.peer == 0 {
            // Not known yet: let the browser acknowledge this one itself.
            return (true, None);
        }
        let slot = &mut self.seen[ch][seq as usize % REMEMBER];
        let again = *slot == seq as u32;
        *slot = seq as u32;
        let p = self.peer.to_be_bytes();
        let s = seq.to_be_bytes();
        let ack = [0x4f, 0x45, 0x74, 0x03, p[0], p[1], ch as u8, 0, 0, s[0], s[1]];
        (!again, Some(ack))
    }

    /// A datagram from the browser. Returns whether to pass it on to the server. The
    /// browser's acknowledgement of a packet the proxy has already acknowledged is dropped.
    pub fn from_client(&mut self, d: &[u8]) -> bool {
        if !is_luanti(d) || d.len() < HEADER + 4 || d[HEADER] != 0 || d[HEADER + 1] != 0 {
            return true;
        }
        let ch = d[6] as usize;
        let seq = u16::from_be_bytes([d[9], d[10]]);
        self.seen[ch][seq as usize % REMEMBER] != seq as u32
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn packet(peer: u16, ch: u8, rest: &[u8]) -> Vec<u8> {
        let mut v = PROTOCOL_ID.to_vec();
        v.extend_from_slice(&peer.to_be_bytes());
        v.push(ch);
        v.extend_from_slice(rest);
        v
    }
    /// A reliable packet carrying one byte of payload.
    fn reliable(ch: u8, seq: u16, payload: u8) -> Vec<u8> {
        let s = seq.to_be_bytes();
        packet(1, ch, &[3, s[0], s[1], 1, payload])
    }
    fn set_peer_id(seq: u16, id: u16) -> Vec<u8> {
        let (s, i) = (seq.to_be_bytes(), id.to_be_bytes());
        packet(1, 0, &[3, s[0], s[1], 0, 1, i[0], i[1]])
    }
    fn client_ack(peer: u16, ch: u8, seq: u16) -> Vec<u8> {
        let s = seq.to_be_bytes();
        packet(peer, ch, &[0, 0, s[0], s[1]])
    }

    #[test]
    fn nothing_is_acknowledged_before_the_peer_id_is_known() {
        let mut f = Filter::default();
        assert_eq!(f.from_server(&reliable(0, 65500, 9)), (true, None));
        // so the browser's own acknowledgement goes through
        assert!(f.from_client(&client_ack(0, 0, 65500)));
    }

    #[test]
    fn the_peer_id_packet_is_passed_on_and_acknowledged() {
        let mut f = Filter::default();
        let (pass, ack) = f.from_server(&set_peer_id(65500, 0x1234));
        assert!(pass);
        assert_eq!(ack.unwrap(), [0x4f, 0x45, 0x74, 0x03, 0x12, 0x34, 0, 0, 0, 0xff, 0xdc]);
    }

    #[test]
    fn a_copy_is_acknowledged_again_but_not_passed_on() {
        let mut f = Filter::default();
        f.from_server(&set_peer_id(65500, 7));
        let (pass1, ack1) = f.from_server(&reliable(2, 100, 1));
        let (pass2, ack2) = f.from_server(&reliable(2, 100, 1));
        assert!(pass1 && !pass2);
        assert_eq!(ack1, ack2);
        assert!(ack1.is_some());
    }

    #[test]
    fn channels_count_separately() {
        let mut f = Filter::default();
        f.from_server(&set_peer_id(65500, 7));
        assert!(f.from_server(&reliable(0, 5, 1)).0);
        assert!(f.from_server(&reliable(2, 5, 1)).0);
    }

    #[test]
    fn the_browsers_ack_is_dropped_only_for_packets_the_proxy_acknowledged() {
        let mut f = Filter::default();
        f.from_server(&set_peer_id(65500, 7));
        f.from_server(&reliable(0, 10, 1));
        assert!(!f.from_client(&client_ack(7, 0, 10)));
        // the server's own packet number 11 was never acknowledged here
        assert!(f.from_client(&client_ack(7, 0, 11)));
        // and channel 1 is a different counter
        assert!(f.from_client(&client_ack(7, 1, 10)));
    }

    #[test]
    fn everything_else_passes_untouched() {
        let mut f = Filter::default();
        f.from_server(&set_peer_id(65500, 7));
        // an ordinary (unreliable) packet, type 1
        assert_eq!(f.from_server(&packet(1, 1, &[1, 0x32, 0, 0])), (true, None));
        // a ping from the browser: control type 2
        assert!(f.from_client(&packet(7, 0, &[0, 2, 0, 0])));
        // not Luanti at all, and too short
        assert_eq!(f.from_server(b"hello world, not luanti"), (true, None));
        assert!(f.from_client(b"x"));
    }

    #[test]
    fn sequence_numbers_wrap() {
        let mut f = Filter::default();
        f.from_server(&set_peer_id(65500, 7));
        for seq in [65534u16, 65535, 0, 1] {
            assert!(f.from_server(&reliable(0, seq, 1)).0, "{}", seq);
        }
        assert!(!f.from_server(&reliable(0, 0, 1)).0);
    }
}
