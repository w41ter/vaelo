// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::time::{Duration, Instant};

#[derive(Debug)]
pub struct WorkerCpu {
    #[cfg(target_os = "linux")]
    clocks: Vec<libc::clockid_t>,
}

pub struct Sample {
    wall: Instant,
    cpu: Vec<Duration>,
}

impl WorkerCpu {
    pub fn runtime(workers: usize) -> Result<(tokio::runtime::Runtime, Self), Box<dyn Error>> {
        let mut builder = tokio::runtime::Builder::new_multi_thread();
        builder.worker_threads(workers).enable_all();
        #[cfg(target_os = "linux")]
        {
            let (sender, receiver) = std::sync::mpsc::channel();
            builder.on_thread_start(move || {
                let mut clock = 0;
                // SAFETY: pthread_self identifies this live worker, and clock is writable.
                let result =
                    unsafe { libc::pthread_getcpuclockid(libc::pthread_self(), &mut clock) };
                let _ = sender.send(if result == 0 {
                    Ok(clock)
                } else {
                    Err(std::io::Error::from_raw_os_error(result))
                });
            });
            let runtime = builder.build()?;
            // Receive all runtime workers before any blocking tasks can start.
            let mut clocks = Vec::with_capacity(workers);
            for _ in 0..workers {
                clocks.push(receiver.recv()??);
            }
            Ok((runtime, Self { clocks }))
        }
        #[cfg(not(target_os = "linux"))]
        Ok((builder.build()?, Self {}))
    }

    pub fn sample(&self) -> Result<Sample, std::io::Error> {
        #[cfg(target_os = "linux")]
        let cpu = self.clocks.iter().map(|&clock| read_clock(clock)).collect::<Result<_, _>>()?;
        #[cfg(not(target_os = "linux"))]
        let cpu = Vec::new();
        Ok(Sample { wall: Instant::now(), cpu })
    }

    pub fn print(&self, role: &str, start: Sample, end: Sample) {
        let elapsed = end.wall.duration_since(start.wall).as_secs_f64();
        for (index, (start_cpu, end_cpu)) in start.cpu.iter().zip(&end.cpu).enumerate() {
            let usage = (*end_cpu - *start_cpu).as_secs_f64() / elapsed * 100.0;
            println!("{role} worker {} cpu usage: {usage:.2}%", index + 1);
        }
        #[cfg(not(target_os = "linux"))]
        println!("{role} worker cpu usage: unavailable (requires Linux)");
    }
}

#[cfg(target_os = "linux")]
fn read_clock(clock: libc::clockid_t) -> Result<Duration, std::io::Error> {
    let mut time = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: clock belongs to a worker whose runtime is still alive; time is
    // writable.
    if unsafe { libc::clock_gettime(clock, &mut time) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(Duration::new(time.tv_sec as u64, time.tv_nsec as u32))
}
