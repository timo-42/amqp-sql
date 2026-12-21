//! Paired management links use the normal declaration and clear transactions.
use super::{Connections, Errno, EventFlags, Handle, Right, accounts, amqp10, database, idle};
use amqp10::management::{self, Operation};

fn status(error: u16) -> u16 {
    match error {
        403 | 404 | 413 | 400 => error,
        540 => 400,
        405 | 406 => 409,
        _ => 503,
    }
}

impl Connections<'_> {
    fn unpaired(&mut self, key: Handle, index: usize, now: u64) -> Result<(), Errno> {
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let b = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        let link = b
            .links
            .get_mut(index)
            .and_then(Option::as_mut)
            .ok_or(Errno::PROTO)?;
        link.discard(&mut self.messages);
        let n = link
            .cancel(b"amqp:precondition-failed", &mut c.output)
            .map_err(|_| Errno::PROTO)?;
        link.arm(now);
        c.action = None;
        c.waiting = false;
        c.queue(&self.poll, key, now, n)
    }

    pub(super) fn management(
        &mut self,
        key: Handle,
        now: u64,
        job: Option<&database::Job>,
    ) -> Result<(), Errno> {
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let b = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        let Some(amqp10::Action::Manage { index, length }) = c.action else {
            return Err(Errno::PROTO);
        };
        c.used = 0;
        c.target = 8;
        let frame = c.transport.as_ref().ok_or(Errno::PROTO)?.peer_frame();
        let Ok(limit) = management::capacity(b.links, index, frame) else {
            return self.unpaired(key, index, now);
        };
        let limit = limit.min(self.messages.width);
        let link = b
            .links
            .get(index)
            .and_then(Option::as_ref)
            .ok_or(Errno::PROTO)?;
        let channel = link.channel();
        let data = link
            .payload(&mut self.messages, &[], length)
            .map_err(|_| Errno::PROTO)?;
        let mut scratch = [0; 4096];
        let mut request = management::decode(data, &mut scratch).map_err(|_| Errno::PROTO)?;
        if let Some(slot) = self.database.first() {
            request.broker_id = slot.broker_id;
        }
        let mut response = [0; 3800];
        let out = response.get_mut(..limit).ok_or(Errno::INVAL)?;
        let (code, ready, consumers, flags) = if let Some(done) = job {
            let flags = match (done.inspection, done.error) {
                (Some(database::Inspection::Bindings), None) => {
                    request.bindings(done.reply()).map_err(|_| Errno::PROTO)?;
                    0
                }
                (Some(database::Inspection::Queue(flags)), None) => {
                    request.inspected(done.reply()).map_err(|_| Errno::PROTO)?;
                    flags
                }
                _ => 0,
            };
            (
                done.error.map_or(200, status),
                done.ready,
                done.consumer_count,
                flags,
            )
        } else {
            // Reserve enough space for the largest successful reply before mutating.
            let submitted = submit(
                &request,
                out,
                &b.permissions,
                self.database,
                &self.poll,
                (now, self.owner),
                (key, channel),
            );
            let Err(error) = submitted else {
                return c.interest(&self.poll, key, EventFlags::empty());
            };
            (status(error), 0, 0, 0)
        };
        let len = request
            .response(code, ready, consumers, flags, out)
            .or_else(|_| request.response(413, 0, 0, 0, out))
            .map_err(|_| Errno::PROTO)?;
        let n = management::complete(
            index,
            out.get(..len).ok_or(Errno::INVAL)?,
            b.links,
            b.sessions,
            &mut self.messages,
            c.output.get_mut(c.pending..).ok_or(Errno::INVAL)?,
        )
        .map_err(|_| Errno::PROTO)?;
        if let Some(Some(link)) = b.links.get_mut(index) {
            if link.pending_response() {
                c.management_cursor = Some(0);
            }
            link.arm(now);
        }
        c.action = None;
        c.waiting = false;
        c.append(&self.poll, key, now, n)
    }
}

fn submit(
    request: &management::Request<'_>,
    out: &mut [u8],
    permissions: &super::Permissions,
    slots: &mut [database::Slot<'_>],
    poll: &super::OwnedFd,
    (now, owner): (u64, i64),
    (key, channel): (Handle, u16),
) -> Result<(), u16> {
    if let Operation::Error(code) = request.operation {
        return Err(code);
    }
    request
        .response(200, u32::MAX, u32::MAX, 0, out)
        .map_err(|_| 413u16)?;
    let job = || database::Job::new(key, channel);
    match request.operation {
        Operation::Declare(d) => {
            accounts::queue(permissions, &d)?;
            let db = idle(slots)?;
            if d.passive {
                db.inspect(poll, now, owner, job(), d.name)
            } else {
                db.submit(poll, now, owner, key, channel, d)
            }
        }
        Operation::Topology(r) | Operation::Bindings(r) => {
            accounts::topology(permissions, &r)?;
            let db = idle(slots)?;
            if matches!(request.operation, Operation::Bindings(_)) {
                db.bindings(poll, now, owner, job(), r)
            } else {
                return db
                    .topology(poll, now, owner, job(), r)
                    .map_err(|e| if e == Errno::BADMSG { 400 } else { 506 });
            }
        }
        Operation::Clear(r) => {
            permissions.require(
                if r.delete {
                    Right::Configure
                } else {
                    Right::Read
                },
                r.name,
            )?;
            idle(slots)?.clear(poll, now, owner, job(), r)
        }
        Operation::Error(code) => return Err(code),
    }
    .map_err(|e| if e == Errno::BADMSG { 400u16 } else { 506u16 })
}
