use std::{
    collections::HashMap,
    net::IpAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;
#[derive(Default)]
struct Counts {
    total: usize,
    ips: HashMap<IpAddr, usize>,
}
pub struct Admission {
    total: usize,
    per_ip: usize,
    counts: Mutex<Counts>,
}
pub struct ConnectionPermit {
    owner: Arc<Admission>,
    ip: IpAddr,
}
impl Admission {
    pub fn new(total: usize, per_ip: usize) -> Arc<Self> {
        Arc::new(Self {
            total,
            per_ip,
            counts: Mutex::new(Counts::default()),
        })
    }
    pub fn try_acquire(self: &Arc<Self>, ip: IpAddr) -> Option<ConnectionPermit> {
        let ip = match ip {
            IpAddr::V6(ip) => ip
                .to_ipv4_mapped()
                .map(IpAddr::V4)
                .unwrap_or(IpAddr::V6(ip)),
            ip => ip,
        };
        let mut s = self.counts.lock().unwrap();
        if s.total >= self.total || s.ips.get(&ip).copied().unwrap_or(0) >= self.per_ip {
            return None;
        }
        s.total += 1;
        *s.ips.entry(ip).or_default() += 1;
        Some(ConnectionPermit {
            owner: self.clone(),
            ip,
        })
    }
}
impl Drop for ConnectionPermit {
    fn drop(&mut self) {
        let mut s = self.owner.counts.lock().unwrap();
        s.total -= 1;
        let count = s.ips.get_mut(&self.ip).expect("live connection IP");
        *count -= 1;
        if *count == 0 {
            s.ips.remove(&self.ip);
        }
    }
}
pub struct TokenBucket {
    rate: u128,
    period: u128,
    capacity: u128,
    credit: u128,
    last: Instant,
}
impl TokenBucket {
    pub fn new(rate: usize, period: Duration, burst: usize, now: Instant) -> Self {
        let period = period.as_nanos();
        let capacity = (burst as u128)
            .checked_mul(period)
            .expect("validated bucket");
        Self {
            rate: rate as u128,
            period,
            capacity,
            credit: capacity,
            last: now,
        }
    }
    pub fn take(&mut self, now: Instant) -> bool {
        let refill = now
            .duration_since(self.last)
            .as_nanos()
            .saturating_mul(self.rate);
        self.credit = self.credit.saturating_add(refill).min(self.capacity);
        self.last = now;
        if self.credit < self.period {
            return false;
        }
        self.credit -= self.period;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn releasing_permits_empties_the_per_ip_map() {
        let gate = Admission::new(8, 8);
        let permits: Vec<_> = (1..=3)
            .map(|n| gate.try_acquire(IpAddr::from([192, 0, 2, n])).unwrap())
            .collect();
        assert_eq!(gate.counts.lock().unwrap().ips.len(), 3);
        drop(permits);
        let counts = gate.counts.lock().unwrap();
        assert_eq!(counts.total, 0);
        assert!(
            counts.ips.is_empty(),
            "per-IP entries must not outlive their last connection"
        );
    }
}
