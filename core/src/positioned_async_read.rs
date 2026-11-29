use crate::{BytePosition, ByteReader, Bytes};
use futures::{
    StreamExt,
    io::{AsyncBufRead, AsyncRead},
    stream::{self, BoxStream},
};
use std::{
    io,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, ready},
};

/// A position observer. Marking records the first subsequently consumed byte,
/// including when a buffered chunk or a compression frame ends at the mark.
#[derive(Clone, Default)]
pub struct PositionObserver(Arc<Mutex<Observed>>);
#[derive(Default)]
struct Observed {
    current: Option<BytePosition>,
    marked: Option<BytePosition>,
    armed: bool,
}
impl PositionObserver {
    pub fn position(&self) -> Option<BytePosition> {
        self.0.lock().unwrap().current
    }
    pub fn mark(&self) {
        let mut state = self.0.lock().unwrap();
        state.marked = None;
        state.armed = true;
    }
    pub fn marked_position(&self) -> Option<BytePosition> {
        self.0.lock().unwrap().marked
    }
}
/// Buffered input whose position advances only when bytes are consumed.
pub struct PositionedAsyncRead {
    input: BoxStream<'static, io::Result<Bytes>>,
    bytes: Bytes,
    observer: PositionObserver,
}
/// Construct without I/O. Each chunk retains its own coordinate origin.
pub fn into_positioned_async_read(
    reader: Box<dyn ByteReader>,
    operation: &'static str,
) -> PositionedAsyncRead {
    let observer = PositionObserver::default();
    observer.0.lock().unwrap().current = reader.position();
    let positions = observer.clone();
    let input = stream::try_unfold(
        (reader, positions),
        move |(mut reader, positions)| async move {
            // Capture the next chunk's origin before reading; consumption alone
            // advances it until the chunk is exhausted.
            positions.0.lock().unwrap().current = reader.position();
            let bytes = crate::next_nonempty(reader.as_mut(), || crate::empty_chunk(operation))
                .await
                .map_err(crate::error::byte_input_error)?;
            Ok(bytes.map(|bytes| (bytes, (reader, positions))))
        },
    );
    PositionedAsyncRead {
        input: input.boxed(),
        bytes: Bytes::new(),
        observer,
    }
}
impl PositionedAsyncRead {
    pub fn position(&self) -> Option<BytePosition> {
        self.observer.position()
    }
    pub fn observer(&self) -> PositionObserver {
        self.observer.clone()
    }
}
impl AsyncBufRead for PositionedAsyncRead {
    fn poll_fill_buf(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        let this = self.get_mut();
        if this.bytes.is_empty() {
            let Some(bytes) = ready!(this.input.as_mut().poll_next(cx)).transpose()? else {
                return Poll::Ready(Ok(&this.bytes));
            };
            this.bytes = bytes;
        }
        Poll::Ready(Ok(&this.bytes))
    }
    fn consume(self: Pin<&mut Self>, amount: usize) {
        let this = self.get_mut();
        crate::validation::validate_buffer_consumption(amount, this.bytes.len());
        if amount > 0 {
            let mut state = this.observer.0.lock().unwrap();
            if state.armed {
                state.marked = state.current;
                state.armed = false;
            }
            state.current = state.current.map(|p| p.advance(amount as u64));
            this.bytes = this.bytes.slice(amount..);
        }
    }
}
impl AsyncRead for PositionedAsyncRead {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        output: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        crate::async_read::poll_read_from_buf(self, cx, output)
    }
}
