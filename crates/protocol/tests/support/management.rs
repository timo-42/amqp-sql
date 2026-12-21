//! Exercise the same negotiated pair in the model and instruction benchmark.
use super::payloads;
use amqp_sql_protocol::{
    Access,
    amqp10::{Action, Connection, Error, Link, Session, management},
};

pub fn request(
    login: &impl Access,
    maximum: u32,
    sessions: &mut [Session],
    links: &mut [Option<Link>],
    pool: &mut payloads::Pool<4096>,
    out: &mut [u8],
) -> Result<(Connection, usize), Error> {
    let (mut c, _) = Connection::start(4096, 4, 8, out)?;
    let mut data = *include_bytes!("../../../../fuzz/corpus/amqp10/management-fragments");
    data[62..66].copy_from_slice(&maximum.to_be_bytes());
    let mut data = &data[..];
    for _ in 0..8 {
        let n = c.input_size(&data[..8])?;
        let (frame, rest) = data.split_at(n);
        match c.link(frame, sessions, links, pool, out)? {
            None => {
                c.receive(frame, login, sessions, out)?;
            }
            Some(Action::Reply(_)) => {}
            Some(Action::Manage { index: 0, length }) => {
                let payload =
                    links[0]
                        .as_ref()
                        .ok_or(Error::Sequence)?
                        .payload(pool, &[], length)?;
                let n = management::decode(payload, &mut [0; 4096])?.response(200, 0, 0, 0, out)?;
                assert!(n > 479);
                return Ok((c, n));
            }
            _ => return Err(Error::Sequence),
        }
        data = rest;
    }
    Err(Error::Sequence)
}
