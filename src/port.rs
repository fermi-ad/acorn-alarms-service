//! A structure for coordinating send/receive handles of a channel

#[cfg(test)]
use tokio::sync::mpsc::error::TryRecvError;

use tokio::sync::mpsc::{self, error::SendError};

pub fn new_channel_pair<T, U>(size: usize) -> (Port<T, U>, Port<U, T>) {
    let (t_tx, t_rx) = mpsc::channel(size);
    let (u_tx, u_rx) = mpsc::channel(size);
    (
        Port {
            incoming_rx: t_rx,
            outgoing_tx: u_tx,
        },
        Port {
            incoming_rx: u_rx,
            outgoing_tx: t_tx,
        },
    )
}

pub struct Port<I, O> {
    incoming_rx: mpsc::Receiver<I>,
    outgoing_tx: mpsc::Sender<O>,
}

impl<I, O> Port<I, O> {
    pub async fn recv(&mut self) -> Option<I> {
        self.incoming_rx.recv().await
    }

    pub async fn send(&self, outgoing: O) -> Result<(), SendError<O>> {
        self.outgoing_tx.send(outgoing).await
    }

    #[cfg(test)]
    pub fn try_recv(&mut self) -> Result<I, TryRecvError> {
        self.incoming_rx.try_recv()
    }
}
