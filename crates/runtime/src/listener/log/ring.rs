//! Fixed log notices. No client-controlled bytes enter the ring.
pub const CAPACITY: usize = 16;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Notice {
    Authentication,
    Admission,
    Database,
    Messages,
    DatabasePressure,
    Recovered,
    Shutdown,
}

impl Notice {
    pub fn line(self) -> &'static [u8] {
        match self {
            Self::Authentication => b"amqp-sql: authentication failures\n",
            Self::Admission => b"amqp-sql: connections refused\n",
            Self::Database => b"amqp-sql: database operations failed\n",
            Self::Messages => b"amqp-sql: message buffer pressure\n",
            Self::DatabasePressure => b"amqp-sql: database pressure\n",
            Self::Recovered => b"amqp-sql: publisher pressure cleared\n",
            Self::Shutdown => b"amqp-sql: draining connections\n",
        }
    }
}

pub struct Ring {
    entries: [Notice; CAPACITY],
    head: usize,
    len: usize,
}

impl Ring {
    pub const fn new() -> Self {
        Self {
            entries: [Notice::Shutdown; CAPACITY],
            head: 0,
            len: 0,
        }
    }

    pub fn push(&mut self, notice: Notice) -> bool {
        if self.len == CAPACITY {
            return false;
        }
        let index = (self.head + self.len) % CAPACITY;
        let Some(slot) = self.entries.get_mut(index) else {
            std::process::abort();
        };
        *slot = notice;
        self.len += 1;
        true
    }

    pub fn pop(&mut self) -> Option<Notice> {
        if self.len == 0 {
            return None;
        }
        let Some(&notice) = self.entries.get(self.head) else {
            std::process::abort()
        };
        self.head = (self.head + 1) % CAPACITY;
        self.len -= 1;
        Some(notice)
    }
}
