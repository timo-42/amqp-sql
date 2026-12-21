//! Tiny fixed reservation model for tests, fuzzing and benchmarks.
use amqp_sql_protocol::amqp10::Payloads;

pub struct Pool<const N: usize> {
    pub occupied: bool,
    data: [u8; N],
}
impl<const N: usize> Pool<N> {
    pub fn new() -> Self {
        Self {
            occupied: false,
            data: [0; N],
        }
    }
}
impl<const N: usize> Payloads for Pool<N> {
    fn limit(&self) -> usize {
        N
    }
    fn acquire(&mut self) -> Option<u64> {
        if self.occupied {
            return None;
        }
        self.occupied = true;
        Some(17)
    }
    fn bytes(&mut self, token: u64) -> Option<&mut [u8]> {
        assert_eq!(token, 17);
        assert!(self.occupied);
        Some(&mut self.data)
    }
    fn release(&mut self, token: u64) {
        assert_eq!(token, 17);
        assert!(self.occupied);
        self.occupied = false;
    }
}
