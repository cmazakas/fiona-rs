// Copyright 2024-2026 Christian Mazakas
// Distributed under the Boost Software License, Version 1.0. (See accompanying
// file LICENSE.txt or copy at http://www.boost.org/LICENSE_1_0.txt)

//! Fiona is a single-threaded asynchronous runtime that aims to leverage all of
//! `io_uring`'s (currently) unique features. This includes support for
//! multishot operations and use of registered buffers. Fiona is competitively
//! fast compared to its peers and can scale up dramatically well on just a
//! single thread.
//!
//! Fiona is strongly rooted in the idea of value semantics. By this, we mean
//! that Fiona does not use thread-local storage like many runtimes in the Rust
//! ecosystem do. Instead, Fiona has users pass around a handle to a runtime,
//! called an [Executor], by value. Executors are used to spawn work on the
//! runtime and are also used to create I/O objects, which includes sockets,
//! file handles, and high-resolution timers. Fiona's interface takes a lot of
//! inspiration from Boost.Asio.
//!
//! # Example
//!
//! ```
//! // Create the IoContext, which owns the ring, provided buffer groups,
//! // registered buffers, etc.
//! let mut ioc = fiona::IoContext::new();
//!
//! // Create an instance of an Executor, which is a lightweight handle used
//! // to manipulate the IoContext data.
//! let ex = ioc.get_executor();
//!
//! // Spawn work onto the backing task queues using this Executor.
//! ex.spawn(async { println!("Hello, world!");});
//!
//! // `ioc.run()` forms an exclusive mutable borrow over the runtime and runs
//! // until all the spawned tasks are completed.
//! let n = ioc.run();
//!
//! // `run()` returns the number of tasks completed by the runtime.
//! assert_eq!(n, 1);
//! ```
//!
//! # Usage
//!
//! * To setup a TCP server or client, see the documentation for [net].
//! * To read and write files, see the documentation for [fs].
//! * To use high-resolution ring-backed timers, see [time].
//! * To use coarse-grain timers backed by a hierarchical timer wheel, see
//!   [timer_wheel].
//! * To setup a TLS server or client, see [tls].

#![feature(ptr_metadata, local_waker, sync_unsafe_cell, unsafe_pinned)]
#![warn(clippy::pedantic)]
#![allow(
    clippy::mutable_key_type,
    clippy::missing_panics_doc,
    clippy::missing_errors_doc,
    clippy::cast_ptr_alignment,
    clippy::too_many_lines,
    clippy::similar_names,
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    clippy::cast_possible_truncation,
    clippy::struct_excessive_bools
)]

use crate::{
    io_ops::IoOpsMap,
    net::TcpStream,
    timer_wheel::{TimerWheel, round_up_ms},
};
use liburing_rs::{
    __kernel_timespec, AF_INET, AF_INET6, IORING_CQE_BUFFER_SHIFT, IORING_CQE_F_MORE,
    IORING_CQE_F_NOTIF, IORING_SETUP_COOP_TASKRUN, IORING_SETUP_CQSIZE, IORING_SETUP_DEFER_TASKRUN,
    IORING_SETUP_NO_SQARRAY, IORING_SETUP_SINGLE_ISSUER, IORING_SETUP_SQ_REWIND,
    IOSQE_CQE_SKIP_SUCCESS, IOSQE_FIXED_FILE, IOSQE_IO_LINK, io_uring, io_uring_buf_ring,
    io_uring_buf_ring_add, io_uring_buf_ring_advance, io_uring_buf_ring_mask, io_uring_cq_advance,
    io_uring_cqe, io_uring_for_each_cqe, io_uring_free_buf_ring, io_uring_get_events,
    io_uring_get_sqe, io_uring_params, io_uring_peek_cqe, io_uring_prep_close_direct,
    io_uring_prep_connect, io_uring_prep_link_timeout, io_uring_prep_msg_ring, io_uring_queue_exit,
    io_uring_queue_init_params, io_uring_register_buffers, io_uring_register_files_sparse,
    io_uring_register_ring_fd, io_uring_register_sync_msg, io_uring_setup_buf_ring,
    io_uring_sq_space_left, io_uring_sqe, io_uring_sqe_set_data, io_uring_sqe_set_data64,
    io_uring_sqe_set_flags, io_uring_submit_and_get_events, io_uring_submit_and_wait,
    io_uring_submit_and_wait_timeout, io_uring_unregister_buf_ring, io_uring_unregister_buffers,
    iovec,
};
use nix::{
    errno::Errno,
    libc::{free, posix_memalign},
    sys::socket::SockaddrStorage,
};
use slotmap::{DefaultKey, KeyData};
use std::{
    alloc::Layout,
    cell::{RefCell, SyncUnsafeCell, UnsafeCell},
    collections::{HashMap, VecDeque},
    ffi::{CString, c_void},
    fmt::Debug,
    future::Future,
    marker::PhantomData,
    mem::{ManuallyDrop, forget},
    ops::{Deref, DerefMut},
    pin::Pin,
    ptr::{self, DynMetadata, NonNull, metadata, null_mut},
    range::Range,
    rc::Rc,
    slice,
    sync::{
        Arc,
        atomic::{
            AtomicBool, AtomicU64,
            Ordering::{AcqRel, Acquire, Relaxed, Release},
        },
        mpsc::{Receiver, Sender},
    },
    task::{Context, ContextBuilder, LocalWaker, Poll, RawWaker, RawWakerVTable, Waker},
    time::{Duration, Instant},
};

mod common;

/// The filesystem module, responsible for allowing users to open files and
/// read/write them.
pub mod fs;

pub mod net;

pub mod time;

pub mod timer_wheel;

pub mod tls;

const PAGE_SIZE: usize = 4096;

//-----------------------------------------------------------------------------

#[repr(C, align(128))]
struct AlignedAtomicU64(AtomicU64);

impl Deref for AlignedAtomicU64 {
    type Target = AtomicU64;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[repr(C, align(128))]
struct AlignedAtomicBool(AtomicBool);

impl Deref for AlignedAtomicBool {
    type Target = AtomicBool;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

//-----------------------------------------------------------------------------

struct DanglingExecutor(*const IoContextFrame);
unsafe impl Send for DanglingExecutor {}
unsafe impl Sync for DanglingExecutor {}

struct DanglingTask(SyncUnsafeCell<*mut TaskHeader>);

unsafe impl Send for DanglingTask {}
unsafe impl Sync for DanglingTask {}

impl DanglingTask {
    fn new(task_header: *mut TaskHeader) -> Self {
        Self(SyncUnsafeCell::new(task_header))
    }

    unsafe fn unsafe_clone(&self) -> DanglingTask {
        unsafe { DanglingTask(SyncUnsafeCell::new(*self.0.get())) }
    }

    unsafe fn task_header<'a>(&self) -> &'a TaskHeader {
        unsafe { &**self.0.get() }
    }

    unsafe fn is_null(&self) -> bool {
        unsafe { (*self.0.get()).is_null() }
    }

    unsafe fn get_inner(&self) -> *mut TaskHeader {
        unsafe { *self.0.get() }
    }

    unsafe fn set_inner(&self, t: &DanglingTask) {
        unsafe { *self.0.get() = *t.0.get() };
    }

    unsafe fn set_next(&self, t: &DanglingTask) {
        unsafe { self.task_header().next.set_inner(t) };
    }

    unsafe fn set_prev(&self, t: &DanglingTask) {
        unsafe { self.task_header().prev.set_inner(t) };
    }

    unsafe fn get_next(&self) -> DanglingTask {
        unsafe { self.task_header().next.unsafe_clone() }
    }

    unsafe fn _get_prev(&self) -> DanglingTask {
        unsafe { self.task_header().prev.unsafe_clone() }
    }
}

//-----------------------------------------------------------------------------

struct TaskHeader {
    strong: SyncUnsafeCell<u64>,
    weak: AlignedAtomicU64,
    task_layout: Layout,
    value_offset: usize,
    future_offset: usize,
    value_vtable: DynMetadata<dyn Erased>,
    future_vtable: DynMetadata<dyn Future<Output = ()> + 'static>,
    sender: Option<Sender<Weak>>,
    ring_fd: i32,
    ex: DanglingExecutor,
    needs_wake: Arc<AlignedAtomicBool>,
    done: SyncUnsafeCell<bool>,
    next: DanglingTask,
    prev: DanglingTask,
}

//-----------------------------------------------------------------------------

struct Task {
    p: NonNull<u8>,
    phantom: PhantomData<dyn Future<Output = ()> + 'static>,
}

trait Erased {}
impl<T> Erased for T {}

impl Task {
    fn task_header_as_ptr(&self) -> *mut TaskHeader {
        self.p.as_ptr().cast()
    }

    fn task_header(&self) -> &TaskHeader {
        unsafe { &*self.p.as_ptr().cast::<TaskHeader>() }
    }

    // unsafe because of potential aliasing violations as Task implements Clone
    // with Rc-like semantics
    unsafe fn poll(&mut self, cx: &mut Context) -> Poll<()> {
        let offset = self.task_header().future_offset;
        let p = unsafe {
            std::ptr::from_raw_parts_mut::<dyn Future<Output = ()> + 'static>(
                self.p.as_ptr().add(offset),
                self.task_header().future_vtable,
            )
        };

        let future = unsafe { Pin::new_unchecked(&mut *p) };
        future.poll(cx)
    }

    #[must_use]
    fn downgrade(this: &Task) -> Weak {
        this.task_header().weak.fetch_add(1, Relaxed);
        Weak {
            p: this.p,
            phantom: PhantomData,
        }
    }

    fn into_raw(this: Self) -> *mut TaskHeader {
        let p = this.p.as_ptr();
        forget(this);
        p.cast::<TaskHeader>()
    }

    unsafe fn from_raw(p: *mut TaskHeader) -> Task {
        Task {
            p: NonNull::new(p.cast()).unwrap(),
            phantom: PhantomData,
        }
    }
}

impl Drop for Task {
    fn drop(&mut self) {
        unsafe { (*self.task_header().strong.get()) -= 1 };
        if unsafe { *self.task_header().strong.get() > 0 } {
            return;
        }

        let future_offset = self.task_header().future_offset;
        let future = unsafe { self.p.add(future_offset).as_ptr() };
        let future = std::ptr::from_raw_parts_mut::<dyn Future<Output = ()> + 'static>(
            future,
            self.task_header().future_vtable,
        );
        let value = unsafe { self.p.add(self.task_header().value_offset).as_ptr() };
        let value =
            std::ptr::from_raw_parts_mut::<dyn Erased>(value, self.task_header().value_vtable);

        unsafe { std::ptr::drop_in_place(value) };
        unsafe { std::ptr::drop_in_place(future) };
        drop(unsafe { Rc::from_raw(self.task_header().ex.0) });

        let weak_count = self.task_header().weak.fetch_sub(1, Release);
        if weak_count > 1 {
            return;
        }
        self.task_header().weak.load(Acquire);

        let layout = self.task_header().task_layout;

        unsafe { std::ptr::drop_in_place(self.p.as_ptr().cast::<TaskHeader>()) };
        unsafe { std::alloc::dealloc(self.p.as_ptr(), layout) };
    }
}

impl Clone for Task {
    fn clone(&self) -> Task {
        unsafe { *self.task_header().strong.get() += 1 };
        Self {
            p: self.p,
            phantom: PhantomData,
        }
    }
}

//-----------------------------------------------------------------------------

struct Weak {
    p: NonNull<u8>,
    phantom: PhantomData<dyn Future<Output = ()> + 'static>,
}

impl Weak {
    fn into_raw(self) -> *const () {
        let p = self.p.as_ptr().cast();
        std::mem::forget(self);
        p
    }

    unsafe fn from_raw(p: *const ()) -> Weak {
        Weak {
            p: NonNull::new(p.cast_mut().cast::<u8>()).unwrap(),
            phantom: PhantomData,
        }
    }

    fn task_header(&self) -> &TaskHeader {
        unsafe { &*self.p.as_ptr().cast::<TaskHeader>() }
    }

    // Cannot be safely upgraded across thread boundaries.
    // Must only be upgraded on the main thread running the ring.
    unsafe fn upgrade(&self) -> Option<Task> {
        let c = unsafe { *self.task_header().strong.get() };
        if c == 0 {
            return None;
        }
        unsafe { *self.task_header().strong.get() += 1 };
        Some(Task {
            p: self.p,
            phantom: PhantomData,
        })
    }
}

impl Drop for Weak {
    fn drop(&mut self) {
        let weak_count = self.task_header().weak.fetch_sub(1, Release);
        if weak_count > 1 {
            return;
        }
        self.task_header().weak.load(Acquire);
        let layout = self.task_header().task_layout;
        unsafe { std::ptr::drop_in_place(self.p.as_ptr().cast::<TaskHeader>()) };
        unsafe { std::alloc::dealloc(self.p.as_ptr(), layout) };
    }
}

impl Clone for Weak {
    fn clone(&self) -> Self {
        self.task_header().weak.fetch_add(1, Relaxed);
        Self {
            p: self.p,
            phantom: PhantomData,
        }
    }
}

unsafe impl Sync for Weak {}
unsafe impl Send for Weak {}

//-----------------------------------------------------------------------------

unsafe fn task_waker_clone(p: *const ()) -> RawWaker {
    let weak = unsafe { Weak::from_raw(p) };
    std::mem::forget(weak.clone());
    std::mem::forget(weak);
    RawWaker::new(p, &TASK_WAKER_VTABLE)
}

unsafe fn task_wake(p: *const ()) {
    let weak = unsafe { Weak::from_raw(p) };

    let Some(sender) = weak.task_header().sender.as_ref() else {
        return;
    };

    if sender.send(weak.clone()).is_err() {
        return;
    }

    if weak.task_header().needs_wake.swap(false, AcqRel) {
        let ring_fd = weak.task_header().ring_fd;
        let mut sqe = unsafe { std::mem::zeroed::<io_uring_sqe>() };
        unsafe { io_uring_prep_msg_ring(&raw mut sqe, ring_fd, 0, 0, 0) };
        unsafe { io_uring_register_sync_msg(&raw mut sqe) };
    }
}

unsafe fn task_wake_by_ref(p: *const ()) {
    let weak = ManuallyDrop::new(unsafe { Weak::from_raw(p) });

    let Some(sender) = weak.task_header().sender.as_ref() else {
        return;
    };

    if sender.send(ManuallyDrop::into_inner(weak.clone())).is_err() {
        return;
    }

    if weak.task_header().needs_wake.swap(false, AcqRel) {
        let ring_fd = weak.task_header().ring_fd;
        let mut sqe = unsafe { std::mem::zeroed::<io_uring_sqe>() };
        unsafe { io_uring_prep_msg_ring(&raw mut sqe, ring_fd, 0, 0, 0) };
        unsafe { io_uring_register_sync_msg(&raw mut sqe) };
    }
}

unsafe fn task_drop(p: *const ()) {
    let weak = unsafe { Weak::from_raw(p) };
    drop(weak);
}

static TASK_WAKER_VTABLE: RawWakerVTable =
    RawWakerVTable::new(task_waker_clone, task_wake, task_wake_by_ref, task_drop);

fn make_waker(weak: Weak) -> Waker {
    let raw_waker = RawWaker::new(weak.into_raw(), &TASK_WAKER_VTABLE);
    unsafe { Waker::from_raw(raw_waker) }
}

//-----------------------------------------------------------------------------

unsafe fn task_local_waker_clone(p: *const ()) -> RawWaker {
    let weak = unsafe { Weak::from_raw(p) };
    std::mem::forget(weak.clone());
    std::mem::forget(weak);
    RawWaker::new(p, &TASK_LOCAL_WAKER_VTABLE)
}

unsafe fn task_local_wake(p: *const ()) {
    let weak = unsafe { Weak::from_raw(p) };
    if let Some(_task) = unsafe { weak.upgrade() } {
        let ex = unsafe { &*weak.task_header().ex.0 };
        ex.local_task_queue.borrow_mut().push_back(weak);
    }
}

unsafe fn task_local_wake_by_ref(p: *const ()) {
    let weak = ManuallyDrop::new(unsafe { Weak::from_raw(p) });
    if let Some(_task) = unsafe { weak.upgrade() } {
        let ex = unsafe { &*weak.task_header().ex.0 };
        ex.local_task_queue.borrow_mut().push_back((*weak).clone());
    }
}

unsafe fn task_local_drop(p: *const ()) {
    let weak = unsafe { Weak::from_raw(p) };
    drop(weak);
}

static TASK_LOCAL_WAKER_VTABLE: RawWakerVTable = RawWakerVTable::new(
    task_local_waker_clone,
    task_local_wake,
    task_local_wake_by_ref,
    task_local_drop,
);

fn make_local_waker(weak: Weak) -> LocalWaker {
    let raw_waker = RawWaker::new(weak.into_raw(), &TASK_LOCAL_WAKER_VTABLE);
    unsafe { LocalWaker::from_raw(raw_waker) }
}

//-----------------------------------------------------------------------------

#[derive(Copy, Clone)]
struct BufHeader {
    next: isize,
    prev: isize,
    len: usize,
}

struct BufGroup {
    br: *mut io_uring_buf_ring,
    num_bufs: u32,
    buf_len: usize,
    bgid: u16,
    bufs: Vec<u8>,
    buf_headers: Vec<BufHeader>,
    bid_map: Vec<u16>,
    ring: *mut io_uring,
    tail: u32,
}

impl BufGroup {
    fn buf_as_ptr(&mut self, bid: u16) -> *mut u8 {
        assert!(u32::from(bid) < self.num_bufs);
        unsafe { self.bufs.as_mut_ptr().add(self.buf_len * usize::from(bid)) }
    }

    unsafe fn release(&mut self) {
        let ring = self.ring;
        let bgid = self.bgid.into();

        unsafe { io_uring_unregister_buf_ring(ring, bgid) };
        unsafe { io_uring_free_buf_ring(ring, self.br, self.num_bufs, bgid) };
    }
}

//-----------------------------------------------------------------------------

/// A subset of the buffers from a group of [provided
/// buffers](liburing_rs::io_uring_provided_buffers), registered via
/// [`Executor::register_buf_group`].
///
/// While a `BorowedBufs` instance is alive, the buffers are independently held
/// from the backing provided buf group. This is so that the buffers are
/// prevented from being erroneously used for further recv operations. Buffers
/// are returned back to the group upon destruction.
///
/// It is important for application authors to understand this to prevent issues
/// with buffer starvation. The longer a `BorrowedBufs` instance lives, the
/// longer the runtime goes without those buffers being available to it. This
/// means that the lifetime of `BorrowedBuf` instances should be kept to a
/// minimum.
///
/// If no buffers are returned back to the group, operations will begin to fail
/// with `ENOBUFS`. This is a harmless error and means the application should
/// attempt the operation again, and is part of expected normal application
/// flow.
pub struct BorrowedBufs {
    buf_group: *mut BufGroup,
    head: isize,
    tail: isize,
    ex: Executor,
}

/// An iterator over a [`BorrowedBufs`] subsequence.
pub struct BorrowedBufsIterator<'a> {
    bufs: &'a BorrowedBufs,
    buf_id: isize,
}

impl BorrowedBufs {
    fn new(ex: &Executor, buf_group: *mut BufGroup) -> BorrowedBufs {
        BorrowedBufs {
            buf_group,
            ex: ex.clone(),
            head: -1,
            tail: -1,
        }
    }

    /// Returns whether or not the current buffer sequence contains zero
    /// buffers.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.head == -1
    }

    /// Returns an iterator over the current set of borrowed buffers.
    #[must_use]
    pub fn iter(&self) -> BorrowedBufsIterator<'_> {
        self.into_iter()
    }
}

impl Drop for BorrowedBufs {
    /// Returns all of the contained buffers back to the provided buffer group.
    fn drop(&mut self) {
        let buf_group = unsafe { &mut *self.buf_group };
        let br = buf_group.br;
        let mask = io_uring_buf_ring_mask(buf_group.num_bufs);

        let mut count = 0;

        let mut buf_id = self.head;
        while buf_id >= 0 {
            let addr = buf_group.buf_as_ptr(buf_id as u16).cast();
            let tail = &mut buf_group.tail;
            let len = buf_group.buf_len as _;

            unsafe { io_uring_buf_ring_add(br, addr, len, *tail as _, mask, count) };
            buf_group.bid_map[*tail as usize] = buf_id as _;

            *tail = (*tail + 1) & mask as u32;
            count += 1;

            let header = &mut buf_group.buf_headers[buf_id as usize];
            let next = header.next;
            header.next = -1;
            header.prev = -1;
            header.len = 0;

            buf_id = next;
        }

        unsafe { io_uring_buf_ring_advance(br, count) };
        let _ = self.ex; // Suppress unused warnings.
    }
}

impl Debug for BorrowedBufs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let iter = self.iter();
        for buf in iter {
            write!(f, "{buf:?}")?;
        }
        Ok(())
    }
}

impl<'a> IntoIterator for &'a BorrowedBufs {
    type Item = &'a [u8];

    type IntoIter = BorrowedBufsIterator<'a>;

    fn into_iter(self) -> Self::IntoIter {
        BorrowedBufsIterator {
            bufs: self,
            buf_id: self.head,
        }
    }
}

impl<'a> Iterator for BorrowedBufsIterator<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<Self::Item> {
        if self.buf_id < 0 {
            return None;
        }

        let buf_group = unsafe { &mut *self.bufs.buf_group };
        let curr = self.buf_id as usize;
        let len = buf_group.buf_headers[curr].len;
        let next = buf_group.buf_headers[curr].next;
        self.buf_id = next;

        let p = unsafe { (*self.bufs.buf_group).buf_as_ptr(curr as u16) };
        unsafe { Some(slice::from_raw_parts(p, len)) }
    }
}

//-----------------------------------------------------------------------------

#[derive(Debug)]
struct PageAlignedBuf {
    p: *mut c_void,
}

impl PageAlignedBuf {
    fn new(buf_len: usize) -> Result<PageAlignedBuf, Errno> {
        let mut memptr = null_mut();
        let ret = unsafe { posix_memalign(&raw mut memptr, PAGE_SIZE, buf_len) };
        if ret != 0 {
            return Err(Errno::from_raw(ret));
        }
        Ok(PageAlignedBuf { p: memptr })
    }
}

impl Drop for PageAlignedBuf {
    fn drop(&mut self) {
        unsafe { free(self.p) };
    }
}

#[derive(Default, Debug)]
struct FixedBufs {
    bufs: Vec<PageAlignedBuf>,
    iovecs: Vec<iovec>,
    free_bufs: VecDeque<usize>,
}

impl FixedBufs {
    fn get_next_buf(&mut self, ex: &Executor) -> Option<FixedBuf> {
        let buf_idx = self.free_bufs.pop_front();
        let buf_idx = buf_idx?;

        let iov = self.iovecs[buf_idx];

        Some(FixedBuf {
            ex: ex.clone(),
            p: iov.iov_base.cast(),
            len: iov.iov_len,
            buf_idx,
        })
    }
}

/// A `FixedBuf` is an owning handle over a [registered
/// buffer](liburing_rs::io_uring_registered_buffers), acquired via
/// [`Executor::get_fixed_buf`]. Upon destruction, the registered buffer is
/// returned back to the runtime where it can be acquired again.
///
/// # Example
///
/// ```
/// let mut ioc = fiona::IoContext::new();
/// let ex = ioc.get_executor();
/// ex.register_fixed_buffers(16, 1024).unwrap();
///
/// let mut buf = ex.get_fixed_buf().unwrap();
/// assert_eq!(buf.buf_idx(), 0);
///
/// // From here, we can update the contents by exposing a mutable slice via `as_mut_slice()`.
/// let _xs = buf.as_mut_slice();
/// ```
pub struct FixedBuf {
    ex: Executor,
    p: *mut u8,
    len: usize,
    buf_idx: usize,
}

impl FixedBuf {
    /// Obtain an immutable view over the fixed buffer.
    #[must_use]
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.p, self.len) }
    }

    /// Obtain a mutable view over the fixed buffer. This is used when writing
    /// to a file and the data needs to be populated.
    #[inline]
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.p, self.len) }
    }

    /// Obtain the index of the buffer as it was registered with the backing
    /// ring.
    #[must_use]
    #[inline]
    pub fn buf_idx(&self) -> usize {
        self.buf_idx
    }
}

impl Drop for FixedBuf {
    /// Returns the buffer back to the runtime where it can be acquired again
    /// via a call to [`Executor::get_fixed_buf`].
    fn drop(&mut self) {
        self.ex
            .p
            .fixed_bufs
            .borrow_mut()
            .free_bufs
            .push_back(self.buf_idx);
    }
}

impl Deref for FixedBuf {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl DerefMut for FixedBuf {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.as_mut_slice()
    }
}

//-----------------------------------------------------------------------------

mod io_ops {
    use slotmap::{DefaultKey, SlotMap};

    use crate::{Executor, IoUringOp, submit_ring};

    pub struct IoOpsMap {
        slots: SlotMap<DefaultKey, IoUringOp>,
    }

    impl IoOpsMap {
        pub fn with_capacity(capacity: usize) -> IoOpsMap {
            IoOpsMap {
                slots: SlotMap::with_capacity(capacity),
            }
        }

        pub fn len(&self) -> usize {
            self.slots.len()
        }

        pub fn get(&self, key: DefaultKey) -> Option<&IoUringOp> {
            self.slots.get(key)
        }

        pub fn get_mut(&mut self, key: DefaultKey) -> Option<&mut IoUringOp> {
            self.slots.get_mut(key)
        }

        pub fn remove(&mut self, key: DefaultKey) -> Option<IoUringOp> {
            self.slots.remove(key)
        }

        pub fn insert(&mut self, value: IoUringOp, ex: &Executor) -> DefaultKey {
            if self.slots.len() == self.slots.capacity() {
                unsafe { submit_ring(ex.ring()) };
            }
            self.slots.insert(value)
        }
    }
}

//-----------------------------------------------------------------------------

struct IoContextFrame {
    ioring: RefCell<io_uring>,
    params: RefCell<IoContextParams>,
    receiver: RefCell<Receiver<Weak>>,
    sender: RefCell<Sender<Weak>>,
    buf_groups: RefCell<HashMap<u16, Box<UnsafeCell<BufGroup>>>>,
    fixed_bufs: RefCell<FixedBufs>,
    timer_wheel: RefCell<TimerWheel>,
    wheel_start_time: Instant,
    local_task_queue: RefCell<VecDeque<Weak>>,
    io_ops: RefCell<IoOpsMap>,
    needs_wake: Arc<AlignedAtomicBool>,
    head: DanglingTask,
    tail: DanglingTask,
}

impl Drop for IoContextFrame {
    fn drop(&mut self) {
        let ring = &raw mut *self.ioring.borrow_mut();

        let buf_groups = &mut *self.buf_groups.borrow_mut();
        for buf_group in buf_groups.values() {
            unsafe { (*buf_group.get()).release() };
        }
        buf_groups.clear();

        if !self.fixed_bufs.borrow().bufs.is_empty() {
            unsafe { io_uring_unregister_buffers(ring) };
        }

        unsafe { io_uring_queue_exit(ring) };

        let n = self.io_ops.borrow().len();
        if n > 0 {
            eprintln!("IO operation leak detected. {n} ops leaked.");
        }
    }
}

//-----------------------------------------------------------------------------

#[derive(Debug)]
struct RefCount {
    obj_count: usize,
    op_count: usize,
    release_impl: unsafe fn(p: *mut u8),
    obj: *mut u8,
}

unsafe fn add_obj_ref(rc: *mut RefCount) {
    unsafe { (*rc).obj_count += 1 };
}

unsafe fn add_op_ref(rc: *mut RefCount) {
    unsafe { (*rc).op_count += 1 };
}

unsafe fn release_impl<T>(p: *mut u8) {
    let layout = std::alloc::Layout::new::<T>();
    unsafe { std::ptr::drop_in_place(p.cast::<T>()) };
    unsafe { std::alloc::dealloc(p, layout) };
}

unsafe fn release_obj(rc: *mut RefCount) {
    unsafe { (*rc).obj_count -= 1 };
    if unsafe { (*rc).obj_count == 0 && (*rc).op_count == 0 } {
        let fp = unsafe { (*rc).release_impl };
        let p = unsafe { (*rc).obj };
        unsafe { (fp)(p) };
    }
}

unsafe fn release_op(rc: *mut RefCount) {
    unsafe { (*rc).op_count -= 1 };
    if unsafe { (*rc).obj_count == 0 && (*rc).op_count == 0 } {
        let fp = unsafe { (*rc).release_impl };
        let p = unsafe { (*rc).obj };
        unsafe { (fp)(p) };
    }
}

//-----------------------------------------------------------------------------

enum OpType {
    Timeout {
        dur: __kernel_timespec,
    },
    #[allow(dead_code)]
    TimeoutCancel,
    MultishotTcpAccept {
        streams: VecDeque<TcpStream>,
    },
    TcpConnect {
        addr: SockaddrStorage,
        _port: u16,
        ts: __kernel_timespec,
        needs_socket: bool,
        got_socket: bool,
        fd: i32,
    },
    TcpSend {
        num_sent: usize,
        subspan: Range<usize>,
        buf: Vec<u8>,
    },
    TcpSendFixed {
        num_sent: usize,
        subspan: Range<usize>,
        buf: Option<FixedBuf>,
    },

    MultishotTcpRecv {
        bufs: BorrowedBufs,
        buf_group: *mut BufGroup,
    },
    TcpShutdown,
    FdClose,
    FdCancel,
    DropCancel,
    FileOpen {
        path: CString,
        o_direct: bool,
    },
    FileWrite {
        buf: Vec<u8>,
        subspan: Range<usize>,
        offset: u64,
    },
    FileRead {
        buf: Vec<u8>,
        subspan: Range<usize>,
        offset: u64,
    },
    FileWriteFixed {
        buf: Option<FixedBuf>,
        subspan: Range<usize>,
        offset: u64,
    },
    FileReadFixed {
        buf: Option<FixedBuf>,
        subspan: Range<usize>,
        offset: u64,
    },
}

type CqeHandler = fn(ex: &Executor, cqe: &mut io_uring_cqe);

struct IoUringOp {
    ref_count: *mut RefCount,
    initiated: bool,
    done: bool,
    eager_dropped: bool,
    res: i32,
    op_type: OpType,
    local_waker: Option<LocalWaker>,
}

fn make_io_uring_op(ref_count: *mut RefCount, op_type: OpType) -> IoUringOp {
    IoUringOp {
        ref_count,
        initiated: false,
        done: false,
        eager_dropped: false,
        res: -1,
        local_waker: None,
        op_type,
    }
}

//-----------------------------------------------------------------------------

/// The [`IoContext`] is responsible for running the user's posted work and
/// manages the underlying ring.
///
/// The user can configure an `IoContext`'s ring by using the
/// [`IoContextBuilder`] struct, which enables configuration of the size of the
/// submission queue (SQ), the completion queue (CQ), and the amount of direct
/// descriptors that the ring can use.
///
/// The `IoContext` shares ownership of all underlying resources with all
/// [`Executor`] instances. No resources are released until all `Executor`s are
/// dropped along with the `IoContext`.
///
/// # Sizing the `io_uring` Submission Queue and Completion Queue
///
/// When using `io_uring`, it can be very important to appropriately size your
/// SQ and CQ.
///
/// During [`IoContext::run`], the SQ is only submitted to the ring when there
/// is either no more work to be done or the SQ is completely full. This means
/// that there is an inherent scheduling delay between when work items are
/// created and when they're processed. If a SQ is over-sized, it can delay the
/// useful submission of work. Similarly, if the application cannot process CQEs
/// quickly enough, the CQ will become full and the kernel has no choice but to
/// manually handle the backpressure itself, which is a signifcant performance
/// penalty.
///
/// In general, users should prefer a short SQ and a large CQ. For most
/// workloads, an SQ size of 256 is sufficent.
///
/// For a CQ length, typically the larger the better and the exact number that
/// should be used is dependent upon the amount of ingress work. For networking
/// workloads, a deep CQ can be incredibly useful, something along the lines of
/// `16 * 1024` depending on the amount of concurrent connections and how much
/// ingress traffic there is.
///
/// Fiona uses a default SQ size of `256` and a CQ size of `1024`.
///
/// # Choosing the Number of Files
///
/// Fiona makes use of [registered files](https://docs.rs/axboe-liburing/latest/liburing_rs/io_uring_registered_files/index.html).
/// This means that the `IoContext` owns its own table of file descriptors.
/// Similar to how most Linux distributions work today with `ulimit -n`, the
/// user can configure the size of the file table.
///
/// Like modern distros, Fiona uses a default of `1024` file descriptors, but
/// this can be sized to however large a user may need.
///
/// # Example
///
/// ```
/// // Build a default-constructed instance.
/// let mut ioc1 = fiona::IoContext::new();
///
/// // Use the builder pattern to fine-tune parameters.
/// let mut ioc2 = fiona::IoContext::builder()
///     .sq_entries(1024)
///     .cq_entries(1024)
///     .num_files(4096)
///     .build();
///
/// ioc1.get_executor().spawn(async { println!("Doing some work now..."); });
/// ioc1.run();
///
/// ioc2.get_executor().spawn(async { println!("Doing some other work now..."); });
/// ioc2.run();
/// ```
pub struct IoContext {
    p: Rc<IoContextFrame>,
}

impl IoContext {
    /// Create an instance of the [`IoContextBuilder`] which is used to
    /// incrementally configure the parameters used during initialization of the
    /// ring and the `IoContext` itself.
    #[must_use]
    pub fn builder() -> IoContextBuilder {
        IoContextBuilder {
            params: IoContextParams::default(),
        }
    }

    /// Returns a default-constructed `IoContext`. Equivalent to
    /// `IoContext::default()`.
    ///
    /// # Example
    ///
    /// ```
    /// let ioc = fiona::IoContext::default();
    /// let params = ioc.get_executor().get_params();
    /// assert_eq!(params.sq_entries(), 256);
    /// assert_eq!(params.cq_entries(), 1024);
    /// assert_eq!(params.num_files(), 1024);
    /// ```
    #[must_use]
    pub fn new() -> Self {
        Self::builder().build()
    }

    /// Used to obtain an instance of an [`Executor`], which shares ownership of
    /// the underlying ring. Users should use [`Executor::spawn`] to schedule
    /// work before calling [`IoContext::run`].
    #[must_use]
    pub fn get_executor(&self) -> Executor {
        Executor { p: self.p.clone() }
    }

    /// Blocks the current thread until all outstanding tasks are completed.
    /// Returns the amount of completed tasks.
    ///
    /// No work is started until this function is called.
    ///
    /// This function can also be called repeatedly to run more work. So for
    /// example, work can be posted for the `IoContext` to process, it
    /// completes, and then the user is free to schedule additional work and
    /// re-run as many times as needed.
    ///
    /// # Example
    /// ```
    /// let mut ioc = fiona::IoContext::new();
    /// let ex = ioc.get_executor();
    /// ex.spawn(async move { println!("Task 1"); });
    /// ex.spawn(async move { println!("Task 2"); });
    /// ex.spawn({
    ///   let ex = ex.clone();
    ///   async move {
    ///     println!("Captured the Executor!");
    ///   }
    /// });
    ///
    /// let n = ioc.run();
    /// assert_eq!(n, 3);
    /// ```
    pub fn run(&mut self) -> u64 {
        let _guard = RunGuard {
            p: self.p.clone(),
            preserve_head_and_tail: true,
        };

        let mut num_completed = 0;

        let ex = self.get_executor();
        let ring = ex.ring();

        let wheel_start_time = ex.p.wheel_start_time;
        loop {
            {
                let now = wheel_start_time.elapsed().as_millis().try_into().unwrap();
                ex.p.timer_wheel.borrow_mut().poll(now);
            }

            if self.process_task_queues(&mut num_completed) {
                break;
            }

            self.p.needs_wake.store(true, Release);

            if self.process_task_queues(&mut num_completed) {
                break;
            }

            if let Some(next) = ex.p.timer_wheel.borrow().next_expiration_time() {
                let now = Instant::now();
                let next_timeout = wheel_start_time + Duration::from_millis(next);
                // io_uring isn't epoll and supports sub-millisecond timeouts
                // _too_ well, so we have to manually round up
                // to the nearest whole ms otherwise we fire timers a
                // tad too early.
                let sleep_time = round_up_ms(next_timeout.saturating_duration_since(now));

                let mut ts: __kernel_timespec = sleep_time.into();
                let mut cqe = null_mut();
                unsafe {
                    io_uring_submit_and_wait_timeout(
                        ring,
                        &raw mut cqe,
                        1,
                        &raw mut ts,
                        null_mut(),
                    );
                }
            } else {
                unsafe { io_uring_submit_and_wait(ring, 1) };
            }

            process_cqes(&ex);
        }

        num_completed
    }

    fn process_task_queues(&mut self, num_completed: &mut u64) -> bool {
        loop {
            let next = unsafe { self.p.head.get_next().get_inner() };
            let tail = unsafe { self.p.tail.get_inner() };
            if next == tail {
                return true;
            }

            let (local_task, task) = (
                self.p.local_task_queue.borrow_mut().pop_front(),
                self.p.receiver.borrow_mut().try_recv(),
            );

            match (local_task, task) {
                (Some(weak1), Ok(weak2)) => {
                    *num_completed += on_work_item(weak1);
                    *num_completed += on_work_item(weak2);
                }
                (Some(weak1), Err(_)) => {
                    *num_completed += on_work_item(weak1);
                }
                (None, Ok(weak2)) => {
                    *num_completed += on_work_item(weak2);
                }
                _ => {
                    return false;
                }
            }
        }
    }

    fn init_task_list(&self) {
        #[allow(clippy::unused_async)]
        async fn empty() {
            unreachable!()
        }

        let head = &self.p.head;
        let tail = &self.p.tail;

        if !unsafe { head.is_null() } {
            assert!(unsafe { !tail.is_null() });
            return;
        }

        let ex = self.get_executor();

        let dummy_task_head =
            DanglingTask(SyncUnsafeCell::new(Task::into_raw(ex.spawn_impl_helper(empty()))));
        let dummy_task_tail =
            DanglingTask(SyncUnsafeCell::new(Task::into_raw(ex.spawn_impl_helper(empty()))));

        unsafe { head.set_inner(&dummy_task_head) };
        unsafe { tail.set_inner(&dummy_task_tail) };

        unsafe { head.set_next(tail) };
        unsafe { tail.set_prev(head) };
    }
}

impl Drop for IoContext {
    /// Releases all resources associated with the runtime if no other
    /// `Executor` instances are alive.
    fn drop(&mut self) {
        drop(RunGuard {
            p: self.p.clone(),
            preserve_head_and_tail: false,
        });
    }
}

impl Default for IoContext {
    /// Returns a default-constructed `IoContext`. Equivalent to
    /// `IoContext::new()`.
    ///
    /// # Example
    ///
    /// ```
    /// let ioc = fiona::IoContext::default();
    /// let params = ioc.get_executor().get_params();
    /// assert_eq!(params.sq_entries(), 256);
    /// assert_eq!(params.cq_entries(), 1024);
    /// assert_eq!(params.num_files(), 1024);
    /// ```
    fn default() -> Self {
        Self::new()
    }
}

//-----------------------------------------------------------------------------

/// A structure representing the currently configured state of the
/// [`IoContext`]. It describes the sizes of the SQ, CQ, and file table.
#[derive(Clone, Copy)]
pub struct IoContextParams {
    sq_entries: u32,
    cq_entries: u32,
    nr_files: u32,
}

impl IoContextParams {
    /// Returns a default-constructed instance of the `IoContextParams`, which
    /// has a SQ size of 256, CQ size of 1024 and 1024 file entries.
    #[must_use]
    fn new() -> Self {
        Self {
            sq_entries: 256,
            cq_entries: 1024,
            nr_files: 1024,
        }
    }

    /// Obtain the total amount of available SQEs.
    #[must_use]
    pub fn sq_entries(&self) -> u32 {
        self.sq_entries
    }

    /// Obtain the total amount of CQEs the CQ supports.
    #[must_use]
    pub fn cq_entries(&self) -> u32 {
        self.cq_entries
    }

    /// Obtain the size of the table used for registered files.
    #[must_use]
    pub fn num_files(&self) -> u32 {
        self.nr_files
    }
}

impl Default for IoContextParams {
    /// Default-constructs an instance of the `IoContextParams`. Equivalent to
    /// `IoContextParams::new()`.
    fn default() -> Self {
        Self::new()
    }
}

//-----------------------------------------------------------------------------

/// A simple builder struct that enables piecewise configuration of the
/// [`IoContextParams`] that will be used during ring construction.
pub struct IoContextBuilder {
    params: IoContextParams,
}

impl IoContextBuilder {
    /// Sets the size of the SQ to hold at least `n` SQEs.
    #[must_use]
    pub fn sq_entries(mut self, n: u32) -> Self {
        self.params.sq_entries = n;
        self
    }

    /// Sets the size of the CQ to hold at least `n` CQEs.
    #[must_use]
    pub fn cq_entries(mut self, n: u32) -> Self {
        self.params.cq_entries = n;
        self
    }

    /// Sets the size of the file table to hold at least `n` files.
    #[must_use]
    pub fn num_files(mut self, n: u32) -> Self {
        self.params.nr_files = n;
        self
    }

    /// Consumes the current builder instance and produces an [`IoContext`] with
    /// the provided configuration.
    ///
    /// # Example
    /// ```
    /// let builder = fiona::IoContext::builder();
    /// let ioc = builder
    ///     .sq_entries(512)
    ///     .cq_entries(16 * 1024)
    ///     .num_files(64 * 1024)
    ///     .build();
    /// ```
    #[must_use]
    pub fn build(self) -> IoContext {
        let (tx, rx) = std::sync::mpsc::channel();

        let IoContextParams {
            sq_entries,
            cq_entries,
            nr_files,
        } = self.params;

        let mut params = unsafe { std::mem::zeroed::<io_uring_params>() };
        params.sq_entries = sq_entries;
        params.cq_entries = cq_entries;
        params.flags |= IORING_SETUP_CQSIZE;
        params.flags |= IORING_SETUP_SINGLE_ISSUER;
        params.flags |= IORING_SETUP_DEFER_TASKRUN;
        params.flags |= IORING_SETUP_COOP_TASKRUN;
        params.flags |= IORING_SETUP_NO_SQARRAY;
        params.flags |= IORING_SETUP_SQ_REWIND;

        let ioring = unsafe { std::mem::zeroed::<io_uring>() };

        let ioc_frame = IoContextFrame {
            params: RefCell::new(self.params),
            receiver: RefCell::new(rx),
            sender: RefCell::new(tx),
            ioring: RefCell::new(ioring),
            buf_groups: RefCell::new(HashMap::new()),
            fixed_bufs: RefCell::new(FixedBufs::default()),
            timer_wheel: RefCell::new(TimerWheel::new()),
            wheel_start_time: Instant::now(),
            local_task_queue: RefCell::new(VecDeque::new()),
            io_ops: RefCell::new(IoOpsMap::with_capacity(1024)),
            needs_wake: Arc::new(AlignedAtomicBool(AtomicBool::new(true))),
            head: DanglingTask(SyncUnsafeCell::new(ptr::null_mut())),
            tail: DanglingTask(SyncUnsafeCell::new(ptr::null_mut())),
        };

        let p = Rc::new(ioc_frame);

        {
            let ring = &raw mut *p.ioring.borrow_mut();
            let ret = unsafe { io_uring_queue_init_params(sq_entries, ring, &raw mut params) };
            assert_eq!(ret, 0);

            let ret = unsafe { io_uring_register_ring_fd(ring) };
            assert_eq!(ret, 1);

            let ret = unsafe { io_uring_register_files_sparse(ring, nr_files) };
            assert_eq!(ret, 0);
        }

        let ioc = IoContext { p };
        ioc.init_task_list();
        ioc
    }
}

//-----------------------------------------------------------------------------

unsafe fn submit_ring(ring: *mut io_uring) {
    let _r = unsafe { io_uring_submit_and_get_events(ring) };
}

fn get_sqe(ex: &Executor) -> *mut io_uring_sqe {
    let ring = ex.ring();
    let mut sqe = unsafe { io_uring_get_sqe(ring) };
    while sqe.is_null() {
        unsafe { submit_ring(ring) };
        sqe = unsafe { io_uring_get_sqe(ring) };
    }
    sqe
}

unsafe fn reserve_sqes(ex: &Executor, n: u32) {
    let ring = ex.ring();
    let r = unsafe { io_uring_sq_space_left(ring) };
    if r < n {
        unsafe { submit_ring(ring) };
    }
}

//-----------------------------------------------------------------------------

struct RunGuard {
    p: Rc<IoContextFrame>,
    preserve_head_and_tail: bool,
}

struct CQEAdvanceGuard {
    ring: *mut io_uring,
    n: usize,
}

impl Drop for CQEAdvanceGuard {
    fn drop(&mut self) {
        if self.n > 0 {
            unsafe { io_uring_cq_advance(self.ring, self.n.try_into().unwrap()) };
        }
    }
}

struct IncrGuard<'a> {
    n: &'a mut usize,
}

impl Drop for IncrGuard<'_> {
    fn drop(&mut self) {
        *self.n += 1;
    }
}

unsafe fn clear_task_list(p: &Rc<IoContextFrame>, preserve_head_and_tail: bool) {
    let mut curr = unsafe { p.head.unsafe_clone() };
    if preserve_head_and_tail {
        curr = unsafe { curr.get_next() };
    }

    while unsafe { !curr.is_null() } {
        let is_tail = unsafe { curr.get_inner() == p.tail.get_inner() };
        if preserve_head_and_tail && is_tail {
            break;
        }

        let next = unsafe { curr.get_next() };
        drop(unsafe { Task::from_raw(curr.get_inner()) });
        curr = next;
    }

    if preserve_head_and_tail {
        unsafe { p.head.set_next(&p.tail) };
        unsafe { p.tail.set_prev(&p.head) };
        return;
    }

    unsafe {
        p.head
            .set_inner(&DanglingTask(SyncUnsafeCell::new(ptr::null_mut())));

        p.tail
            .set_inner(&DanglingTask(SyncUnsafeCell::new(ptr::null_mut())));
    }
}

unsafe fn clear_completion_queue(ex: &Executor) {
    let ring = ex.ring();

    unsafe { submit_ring(ring) };
    unsafe { io_uring_get_events(ring) };

    let mut cqe = std::ptr::null_mut::<io_uring_cqe>();
    while unsafe { io_uring_peek_cqe(ring, &raw mut cqe) } == 0 {
        process_cqes(ex);
        unsafe { io_uring_get_events(ring) };
    }
}

impl Drop for RunGuard {
    fn drop(&mut self) {
        {
            let local_tasks = &mut *self.p.local_task_queue.borrow_mut();
            local_tasks.clear();

            while let Ok(task) = self.p.receiver.borrow_mut().try_recv() {
                drop(task);
            }

            unsafe { clear_task_list(&self.p, self.preserve_head_and_tail) };
        }

        let ex = Executor { p: self.p.clone() };
        unsafe { clear_completion_queue(&ex) };
    }
}

fn process_cqes(ex: &Executor) {
    let ring = ex.ring();

    let mut guard = CQEAdvanceGuard { ring, n: 0 };

    let f = |cqe: *mut io_uring_cqe| {
        unsafe { on_cqe(ex, cqe, &mut guard) };
    };

    unsafe { io_uring_for_each_cqe(ring, f) };
}

unsafe fn on_cqe(ex: &Executor, cqe: *mut io_uring_cqe, guard: &mut CQEAdvanceGuard) {
    let _g = IncrGuard { n: &mut guard.n };

    let cqe = unsafe { &mut *cqe };

    if cqe.user_data == 0 {
        return;
    }

    let cqe_handler = {
        let key_data = cqe.user_data;
        let key = DefaultKey::from(KeyData::from_ffi(key_data));

        let mut borrow_guard = ex.p.io_ops.borrow_mut();
        let io_ops = &mut *borrow_guard;
        let op = io_ops.get(key).unwrap();
        get_cqe_handler(op)
    };

    (cqe_handler)(ex, cqe);
}

fn on_work_item(weak: Weak) -> u64 {
    match unsafe { weak.upgrade() } {
        None => 0,
        Some(mut task) => {
            let done = unsafe { &mut *task.task_header().done.get() };
            if *done {
                return 0;
            }

            let w = make_waker(weak.clone());
            let lw = make_local_waker(weak);

            let mut cx = ContextBuilder::from_waker(&w).local_waker(&lw).build();

            if let Poll::Ready(()) = unsafe { task.poll(&mut cx) } {
                *done = true;

                let prev_task = unsafe { task.task_header().prev.unsafe_clone() };
                let next_task = unsafe { task.task_header().next.unsafe_clone() };

                unsafe { prev_task.set_next(&next_task) };
                unsafe { next_task.set_prev(&prev_task) };

                drop(unsafe { Task::from_raw(task.p.as_ptr().cast()) });

                1
            } else {
                0
            }
        }
    }
}

fn get_cqe_handler(op: &IoUringOp) -> CqeHandler {
    match &op.op_type {
        OpType::Timeout { .. } => on_timeout,
        OpType::TimeoutCancel => todo!(),
        OpType::MultishotTcpAccept { .. } => on_tcp_accept_multishot,
        OpType::TcpConnect { .. } => on_tcp_connect,
        OpType::TcpSend { .. } | OpType::TcpSendFixed { .. } => on_tcp_send,
        OpType::MultishotTcpRecv { .. } => on_tcp_recv_multishot,
        OpType::TcpShutdown | OpType::FdClose | OpType::FdCancel => on_fd_close,
        OpType::DropCancel => on_drop_cancel,
        OpType::FileOpen { .. } => on_file_open,
        OpType::FileWrite { .. } | OpType::FileWriteFixed { .. } => on_file_write,
        OpType::FileRead { .. } | OpType::FileReadFixed { .. } => on_file_read,
    }
}

fn on_timeout(ex: &Executor, cqe: &mut io_uring_cqe) {
    let mut borrow_guard = ex.p.io_ops.borrow_mut();
    let io_ops = &mut *borrow_guard;

    let key_data = cqe.user_data;
    let key = DefaultKey::from(KeyData::from_ffi(key_data));

    let op = io_ops.get_mut(key).unwrap();

    op.done = true;
    op.res = cqe.res;
    if op.eager_dropped {
        let op = io_ops.remove(key).unwrap();
        drop(borrow_guard);

        unsafe { release_op(op.ref_count) };
        return;
    }

    unsafe { release_op(op.ref_count) };
    if let Some(local_waker) = op.local_waker.take() {
        local_waker.wake();
    }
}

fn on_tcp_accept_multishot(ex: &Executor, cqe: &mut io_uring_cqe) {
    let mut stream = None;
    if cqe.res >= 0 {
        stream = Some(TcpStream::new(ex, cqe.res));
    }

    let mut borrow_guard = ex.p.io_ops.borrow_mut();
    let io_ops = &mut *borrow_guard;

    let key_data = cqe.user_data;
    let key = DefaultKey::from(KeyData::from_ffi(key_data));

    let op = io_ops.get_mut(key).unwrap();

    let has_more_cqes = (cqe.flags & IORING_CQE_F_MORE) > 0;
    let OpType::MultishotTcpAccept { ref mut streams } = op.op_type else {
        unreachable!()
    };

    op.res = cqe.res;
    if let Some(stream) = stream {
        streams.push_back(stream);
    }

    if op.eager_dropped {
        if has_more_cqes {
            return;
        }

        op.done = true;

        let op = io_ops.remove(key).unwrap();
        assert!(op.done);

        drop(borrow_guard);

        let rc = op.ref_count;
        unsafe { release_op(rc) };

        return;
    }

    if !has_more_cqes {
        op.done = true;
        unsafe { release_op(op.ref_count) };
    }

    if let Some(local_waker) = op.local_waker.take() {
        local_waker.wake();
    }
}

fn on_tcp_connect(ex: &Executor, cqe: &mut io_uring_cqe) {
    let mut borrow_guard = ex.p.io_ops.borrow_mut();
    let io_ops = &mut *borrow_guard;

    let key_data = cqe.user_data;
    let key = DefaultKey::from(KeyData::from_ffi(key_data));

    let op = io_ops.get_mut(key).unwrap();

    if op.eager_dropped {
        // If the Future was eager-dropped:
        // * We need to release the borrowed direct descriptor back to the pool.
        // * If the connect() succeeded, we need to close() it.

        let OpType::TcpConnect {
            ref mut needs_socket,
            ref mut got_socket,
            ref mut fd,
            ..
        } = op.op_type
        else {
            unreachable!()
        };

        if *needs_socket && !*got_socket && cqe.res >= 0 {
            *got_socket = true;
            *fd = cqe.res;
        }

        let op = io_ops.remove(key).unwrap();
        let OpType::TcpConnect {
            needs_socket,
            got_socket,
            fd,
            ..
        } = op.op_type
        else {
            unreachable!()
        };

        drop(borrow_guard);

        // if our connect() op is borrowing an FD from the runtime,
        // we need to close it and return it
        if needs_socket {
            // this means our socket() call completed with a success
            if got_socket {
                let sqe = get_sqe(ex);

                let fd = fd.try_into().unwrap();

                unsafe { io_uring_prep_close_direct(sqe, fd) };
                unsafe { io_uring_sqe_set_data64(sqe, 0) };
                unsafe { io_uring_sqe_set_flags(sqe, IOSQE_CQE_SKIP_SUCCESS) };
            }
        }

        return;
    }

    let OpType::TcpConnect {
        ref mut needs_socket,
        ref mut got_socket,
        ref mut fd,
        ref addr,
        ref mut ts,
        ..
    } = op.op_type
    else {
        unreachable!()
    };

    // If we hit an error, this is our last CQE.
    // If we don't need a socket, this is our last CQE.
    // If we've already gotten a socket, this is our last CQE.
    if cqe.res < 0 || !*needs_socket || *got_socket {
        op.res = cqe.res;
        op.done = true;

        if let Some(local_waker) = op.local_waker.take() {
            local_waker.wake();
        }

        // If our connect() op is borrowing an FD from the runtime,
        // we need to close it and return it.
        if cqe.res < 0 && *needs_socket && *got_socket {
            let reclaimed_fd = (*fd).try_into().unwrap();
            *fd = -1;

            // this means our socket() call completed with a success
            if *got_socket {
                drop(borrow_guard);

                let sqe = get_sqe(ex);

                unsafe { io_uring_prep_close_direct(sqe, reclaimed_fd) };
                unsafe { io_uring_sqe_set_data64(sqe, 0) };
                unsafe { io_uring_sqe_set_flags(sqe, IOSQE_CQE_SKIP_SUCCESS) };
            }
        }

        return;
    }

    // We expect one more CQE after this, the result of the actual
    // connect() call.
    if *needs_socket && !*got_socket {
        *fd = cqe.res;
        *got_socket = true;

        let (_af, addrlen) = {
            if let Some(x) = addr.as_sockaddr_in() {
                (AF_INET, std::mem::size_of_val(x))
            } else if let Some(x) = addr.as_sockaddr_in6() {
                (AF_INET6, std::mem::size_of_val(x))
            } else {
                unreachable!();
            }
        };

        unsafe { reserve_sqes(ex, 2) };

        let sqe = get_sqe(ex);
        unsafe {
            io_uring_prep_connect(
                sqe,
                *fd,
                std::ptr::from_ref(addr).cast(),
                addrlen.try_into().unwrap(),
            );
        }

        let user_data = key_data;
        unsafe { io_uring_sqe_set_data64(sqe, user_data) };
        unsafe { io_uring_sqe_set_flags(sqe, IOSQE_IO_LINK | IOSQE_FIXED_FILE) };

        let sqe = get_sqe(ex);
        unsafe { io_uring_prep_link_timeout(sqe, std::ptr::from_mut(ts).cast(), 0) };
        unsafe { io_uring_sqe_set_data(sqe, std::ptr::null_mut()) };
        unsafe { io_uring_sqe_set_flags(sqe, IOSQE_CQE_SKIP_SUCCESS) };
    }
}

fn on_tcp_send(ex: &Executor, cqe: &mut io_uring_cqe) {
    let mut borrow_guard = ex.p.io_ops.borrow_mut();
    let io_ops = &mut *borrow_guard;

    let key_data = cqe.user_data;
    let key = DefaultKey::from(KeyData::from_ffi(key_data));

    let op = io_ops.get_mut(key).unwrap();

    let has_more_cqes = (cqe.flags & IORING_CQE_F_MORE) > 0;

    if op.eager_dropped {
        if has_more_cqes {
            return;
        }

        let op = io_ops.remove(key).unwrap();
        drop(borrow_guard);
        unsafe { release_op(op.ref_count) };
        return;
    }

    let (OpType::TcpSend {
        ref mut num_sent, ..
    }
    | OpType::TcpSendFixed {
        ref mut num_sent, ..
    }) = op.op_type
    else {
        unreachable!()
    };

    if has_more_cqes {
        if cqe.res >= 0 {
            *num_sent = cqe.res.try_into().unwrap();
            op.res = cqe.res;
        }

        if cqe.res < 0 {
            op.res = cqe.res;
        }

        return;
    }

    assert!(cqe.flags & IORING_CQE_F_NOTIF > 0);

    op.done = true;

    unsafe { release_op(op.ref_count) };

    if let Some(local_waker) = op.local_waker.take() {
        local_waker.wake();
    }
}

fn on_fd_close(ex: &Executor, cqe: &mut io_uring_cqe) {
    let mut borrow_guard = ex.p.io_ops.borrow_mut();
    let io_ops = &mut *borrow_guard;

    let key_data = cqe.user_data;
    let key = DefaultKey::from(KeyData::from_ffi(key_data));

    let op = io_ops.get_mut(key).unwrap();

    op.done = true;
    op.res = cqe.res;

    if op.eager_dropped {
        let op = io_ops.remove(key).unwrap();

        drop(borrow_guard);

        let rc = op.ref_count;
        unsafe { release_op(rc) };
        return;
    }

    unsafe { release_op(op.ref_count) };
    if let Some(local_waker) = op.local_waker.take() {
        local_waker.wake();
    }
}

fn on_tcp_recv_multishot(ex: &Executor, cqe: &mut io_uring_cqe) {
    let mut borrow_guard = ex.p.io_ops.borrow_mut();
    let io_ops = &mut *borrow_guard;

    let key_data = cqe.user_data;
    let key = DefaultKey::from(KeyData::from_ffi(key_data));

    let op = io_ops.get_mut(key).unwrap();

    let has_more_cqes = (cqe.flags & IORING_CQE_F_MORE) > 0;
    let OpType::MultishotTcpRecv {
        ref mut bufs,
        buf_group,
    } = op.op_type
    else {
        unreachable!()
    };

    if op.eager_dropped {
        if cqe.res > 0 {
            unsafe { append_recv_buffers(buf_group, cqe, bufs) };
        }

        if has_more_cqes {
            return;
        }

        op.done = true;

        let op = io_ops.remove(key).unwrap();
        assert!(op.done);

        drop(borrow_guard);
        let rc = op.ref_count;
        unsafe { release_op(rc) };

        return;
    }

    if !has_more_cqes {
        op.done = true;
        unsafe { release_op(op.ref_count) };
    }

    op.res = cqe.res;
    if cqe.res > 0 {
        unsafe { append_recv_buffers(buf_group, cqe, bufs) };
    }

    if let Some(local_waker) = op.local_waker.take() {
        local_waker.wake();
    }
}

fn on_file_open(ex: &Executor, cqe: &mut io_uring_cqe) {
    let mut borrow_guard = ex.p.io_ops.borrow_mut();
    let io_ops = &mut *borrow_guard;

    let key_data = cqe.user_data;
    let key = DefaultKey::from(KeyData::from_ffi(key_data));

    let op = io_ops.get_mut(key).unwrap();

    op.done = true;
    op.res = cqe.res;

    if op.eager_dropped {
        let op = io_ops.remove(key).unwrap();
        drop(borrow_guard);

        if op.res >= 0 {
            let sqe = get_sqe(ex);
            unsafe { io_uring_prep_close_direct(sqe, op.res as _) };
            unsafe { io_uring_sqe_set_data64(sqe, 0) };
            unsafe { io_uring_sqe_set_flags(sqe, IOSQE_CQE_SKIP_SUCCESS) };
        }

        return;
    }

    if let Some(local_waker) = op.local_waker.take() {
        local_waker.wake();
    }
}

fn on_file_write(ex: &Executor, cqe: &mut io_uring_cqe) {
    let mut borrow_guard = ex.p.io_ops.borrow_mut();
    let io_ops = &mut *borrow_guard;

    let key_data = cqe.user_data;
    let key = DefaultKey::from(KeyData::from_ffi(key_data));

    let op = io_ops.get_mut(key).unwrap();

    op.done = true;
    op.res = cqe.res;

    if op.eager_dropped {
        let op = io_ops.remove(key).unwrap();
        drop(borrow_guard);

        let rc = op.ref_count;
        unsafe { release_op(rc) };
        return;
    }

    unsafe { release_op(op.ref_count) };
    if let Some(local_waker) = op.local_waker.take() {
        local_waker.wake();
    }
}

fn on_file_read(ex: &Executor, cqe: &mut io_uring_cqe) {
    let mut borrow_guard = ex.p.io_ops.borrow_mut();
    let io_ops = &mut *borrow_guard;

    let key_data = cqe.user_data;
    let key = DefaultKey::from(KeyData::from_ffi(key_data));

    let op = io_ops.get_mut(key).unwrap();

    op.done = true;
    op.res = cqe.res;

    if op.eager_dropped {
        let op = io_ops.remove(key).unwrap();
        drop(borrow_guard);

        let rc = op.ref_count;
        unsafe { release_op(rc) };
        return;
    }

    unsafe { release_op(op.ref_count) };
    if let Some(local_waker) = op.local_waker.take() {
        local_waker.wake();
    }
}

fn on_drop_cancel(ex: &Executor, cqe: &mut io_uring_cqe) {
    let mut borrow_guard = ex.p.io_ops.borrow_mut();
    let io_ops = &mut *borrow_guard;

    let key_data = cqe.user_data;
    let key = DefaultKey::from(KeyData::from_ffi(key_data));

    let op = io_ops.remove(key).unwrap();
    drop(borrow_guard);
    unsafe { release_op(op.ref_count) };
}

unsafe fn append_recv_buffers(
    buf_group: *mut BufGroup, cqe: &mut io_uring_cqe, bufs: &mut BorrowedBufs,
) {
    let buf_group = unsafe { &mut *buf_group };
    let buf_len = buf_group.buf_len;
    let num_bufs = buf_group.num_bufs;
    let bid_map = &buf_group.bid_map;
    let buf_headers = &mut buf_group.buf_headers;

    let mask = io_uring_buf_ring_mask(num_bufs) as u32;

    let mut bid = cqe.flags >> IORING_CQE_BUFFER_SHIFT;
    let mut num_bytes = cqe.res as usize;

    while num_bytes > 0 {
        let mut n = buf_len;
        if n > num_bytes {
            n = num_bytes;
        }

        let bg_bid = bid_map[bid as usize];

        if bufs.head < 0 {
            bufs.head = bg_bid as _;
        }

        if bufs.tail >= 0 {
            buf_headers[bufs.tail as usize].next = bg_bid as _;
            buf_headers[bg_bid as usize].prev = bufs.tail;
        }

        buf_headers[bg_bid as usize].len = n;
        bid = (bid + 1) & mask;
        num_bytes -= n;
        bufs.tail = bg_bid as _;

        if num_bytes > 0 {
            buf_headers[bg_bid as usize].next = bid_map[bid as usize] as isize;
            buf_headers[bid_map[bid as usize] as usize].prev = bg_bid as isize;
        }
    }
}

//-----------------------------------------------------------------------------

struct SpawnValue<T> {
    t: Option<T>,
    waker: Option<LocalWaker>,
}

//-----------------------------------------------------------------------------

struct WrapperFuture<T, F: Future<Output = T>> {
    f: F,
    value: *mut SpawnValue<T>,
}

impl<T, F: Future<Output = T>> Future for WrapperFuture<T, F> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        let this = unsafe { self.get_unchecked_mut() };

        let r = unsafe { Pin::new_unchecked(&mut this.f).poll(cx) };
        match r {
            Poll::Pending => Poll::Pending,
            Poll::Ready(t) => {
                let spawn_value = unsafe { &mut *this.value };
                spawn_value.t = Some(t);
                if let Some(w) = spawn_value.waker.take() {
                    w.wake();
                }
                Poll::Ready(())
            }
        }
    }
}

//-----------------------------------------------------------------------------

/// A [`JoinHandle`] permits awaiting a spawned task. Dropping the
/// [`JoinHandle`] does not cancel the backing task.
pub struct JoinHandle<T> {
    done: bool,
    task: Option<Task>,
    _marker: PhantomData<T>,
}

impl<T: Unpin> Unpin for JoinHandle<T> {}

impl<T> Future for JoinHandle<T> {
    type Output = T;

    /// Check if the backing task has completed and if so, return the result.
    #[inline]
    fn poll(self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        assert!(!self.done);
        let this = unsafe { self.get_unchecked_mut() };
        let offset = this.task.as_ref().unwrap().task_header().value_offset;
        let spawn_value = unsafe {
            &mut *this
                .task
                .as_ref()
                .unwrap()
                .p
                .add(offset)
                .cast::<SpawnValue<T>>()
                .as_ptr()
        };

        let result = spawn_value.t.take();
        match result {
            None => {
                spawn_value.waker = Some(cx.local_waker().clone());
                Poll::Pending
            }
            Some(t) => {
                this.done = true;
                this.task = None;
                Poll::Ready(t)
            }
        }
    }
}

//-----------------------------------------------------------------------------

/// The [`Executor`] is a lightweight, cheaply-copyable handle to a ring and all
/// of its associated data.
///
/// The `Executor` is the main way a user interacts with the runtime and it's used for [registered buffers](https://docs.rs/axboe-liburing/latest/liburing_rs/io_uring_registered_buffers/index.html)
/// and [provided buffers](https://docs.rs/axboe-liburing/latest/liburing_rs/io_uring_provided_buffers/index.html).
/// The `Executor` is the mechanism through which callers schedule work, via
/// [`Executor::spawn`] calls. Callers can also inspect the [`IoContextParams`]
/// that were used to conigure the ring via [`Executor::get_params`].
pub struct Executor {
    p: Rc<IoContextFrame>,
}

impl Executor {
    /// Return a copy of the parameters used to configure the ring. See
    /// [`IoContextParams`] for more details.
    #[must_use]
    pub fn get_params(&self) -> IoContextParams {
        *self.p.params.borrow()
    }

    /// Returns whether or not the ring has a provided buffer group with id
    /// `bgid` registered to it.
    #[must_use]
    pub fn has_buf_group(&self, bgid: u16) -> bool {
        self.p.buf_groups.borrow().contains_key(&bgid)
    }

    /// Registers a [provided buffer group](https://docs.rs/axboe-liburing/latest/liburing_rs/io_uring_provided_buffers/index.html)
    /// with the ring, under the id `bgid`. The buffer group will contain
    /// `num_bufs` buffers, each with size `buf_len`. This is accomplished
    /// using a single flat allocation, sub-divided accordingly.
    ///
    /// Provided buffers enable the kernel to select a buffer from a ring buffer
    /// of ids. This is primarily used by the library to support multishot recv,
    /// an io_uring-specific operation where a single recv is scheduled and
    /// completions are posted as ingress traffic is processed, using the
    /// provided buffer ring for buffer selection.
    ///
    /// Multishot io_uring operations require a buffer group id at startup, and
    /// this is manually supplied by the user. The user is responsible for
    /// managing buffer groups and balancing operations among them, if one
    /// buffer group is not sufficient.
    ///
    /// # Example
    /// ```
    /// let ioc = fiona::IoContext::new();
    /// let ex = ioc.get_executor();
    /// // The kernel now has 1024 buffers to choose from, each with a size of
    /// // 1024 bytes.
    /// ex.register_buf_group(1234, 1024, 1024).unwrap();
    /// // We can register another buffer group to use as well.
    /// ex.register_buf_group(4321, 1024, 1024).unwrap();
    ///
    /// assert!(ex.has_buf_group(1234));
    /// assert!(ex.has_buf_group(4321));
    /// ```
    pub fn register_buf_group(
        &self, bgid: u16, num_bufs: u32, buf_len: usize,
    ) -> Result<(), nix::Error> {
        let mut ret = 0_i32;

        let ring = self.ring();
        let nentries = num_bufs;
        let flags = 0;
        let err = &mut ret;

        let buf_ring = unsafe { io_uring_setup_buf_ring(ring, nentries, bgid.into(), flags, err) };
        if buf_ring.is_null() {
            return Err(Errno::from_raw(-ret));
        }

        let mut bufs = vec![
            0;
            buf_len
                .checked_mul(num_bufs as usize)
                .expect("Buffer length overflow.")
        ];
        let mut bid_map = Vec::with_capacity(num_bufs as usize);
        let buf_headers = vec![
            BufHeader {
                next: -1,
                prev: -1,
                len: 0
            };
            num_bufs as usize
        ];

        let mask = io_uring_buf_ring_mask(num_bufs);
        for bid in 0..num_bufs {
            let addr = unsafe { bufs.as_mut_ptr().add(buf_len * bid as usize) };
            unsafe {
                io_uring_buf_ring_add(
                    buf_ring,
                    addr.cast(),
                    buf_len as _,
                    bid as _,
                    mask,
                    bid as _,
                );
            }

            bid_map.push(bid as u16);
        }

        unsafe { io_uring_buf_ring_advance(buf_ring, num_bufs.try_into().unwrap()) };

        let bg = BufGroup {
            br: buf_ring,
            num_bufs,
            buf_len,
            bgid,
            bufs,
            buf_headers,
            ring,
            tail: 0,
            bid_map,
        };

        self.p
            .buf_groups
            .borrow_mut()
            .insert(bgid, Box::new(UnsafeCell::new(bg)));

        Ok(())
    }

    /// Registers a set of buffers with the kernel, via
    /// [`liburing_rs::io_uring_register_buffers`]. These are used by the
    /// runtime for file reads and writes. Once registered, the user can call
    /// [`Executor::get_fixed_buf`] to grab a free buffer from the pool and then
    /// use it for file operations.
    ///
    /// Unliked provided buffers, registered buffers are a single group and as
    /// such have no buffer id. A global set is registered once before usage and
    /// then released by the ring on destruction.
    ///
    /// # Example
    /// ```
    /// let ioc = fiona::IoContext::new();
    /// let ex = ioc.get_executor();
    /// // Registers 128 4KB buffers with the ring.
    /// ex.register_fixed_buffers(128, 4096).unwrap();
    /// let mut buf = ex.get_fixed_buf().unwrap();
    /// buf.as_mut_slice().iter_mut().for_each(|x| { *x = 0x12; });
    /// ```
    pub fn register_fixed_buffers(&self, num_bufs: u32, buf_len: usize) -> Result<(), nix::Error> {
        assert!(
            self.p.fixed_bufs.borrow().bufs.is_empty(),
            "A fixed buffer sequence is already registered."
        );

        Layout::from_size_align(buf_len, PAGE_SIZE).expect("Buffer length overflow.");

        let ring = self.ring();
        let nr_iovecs = num_bufs;

        let mut bufs = Vec::with_capacity(num_bufs as _);
        let mut iovecs = Vec::with_capacity(num_bufs as _);

        for _ in 0..num_bufs {
            let buf = PageAlignedBuf::new(buf_len)?;
            let iov = iovec {
                iov_base: buf.p,
                iov_len: buf_len,
            };

            iovecs.push(iov);
            bufs.push(buf);
        }

        let mut free_bufs = VecDeque::new();
        for i in 0..num_bufs {
            free_bufs.push_back(i as usize);
        }

        let mut registered_bufs = FixedBufs {
            bufs,
            iovecs,
            free_bufs,
        };

        let ret = unsafe {
            io_uring_register_buffers(ring, registered_bufs.iovecs.as_mut_ptr(), nr_iovecs)
        };

        if ret != 0 {
            return Err(Errno::from_raw(ret));
        }

        *self.p.fixed_bufs.borrow_mut() = registered_bufs;

        Ok(())
    }

    /// Returns an instance of [`FixedBuf`] if one is available, or `None`
    /// otherwise. A `FixedBuf` is returned to the registered pool on Drop.
    #[must_use]
    pub fn get_fixed_buf(&self) -> Option<FixedBuf> {
        self.p.fixed_bufs.borrow_mut().get_next_buf(self)
    }

    /// Creates and schedules a task that will run on the next tick of
    /// [`IoContext::run`]. Callers can use the returned [`JoinHandle`] to await
    /// the results of the task. Dropping the `JoinHandle` does not cancel the
    /// backing task.
    ///
    /// # Example
    /// ```
    /// let mut ioc = fiona::IoContext::new();
    /// let ex = ioc.get_executor();
    /// ex.spawn({
    ///     let ex = ex.clone();
    ///     async move {
    ///         let h = ex.spawn(async { vec![1, 2, 3, 4] });
    ///         let xs = h.await;
    ///         println!("{xs:?}");
    ///     }
    /// });
    /// ```
    pub fn spawn<T: 'static, F: Future<Output = T> + 'static>(&self, f: F) -> JoinHandle<T> {
        assert!(unsafe { !self.p.head.get_inner().is_null() });

        let task = self.spawn_impl_helper(f);

        let header = task.task_header();

        unsafe { header.next.set_inner(&self.p.head.get_next()) };
        unsafe { header.prev.set_inner(&self.p.head.unsafe_clone()) };

        unsafe {
            self.p
                .head
                .get_next()
                .set_prev(&DanglingTask::new(task.task_header_as_ptr()));
        }

        unsafe {
            self.p
                .head
                .set_next(&DanglingTask::new(task.task_header_as_ptr()));
        }

        forget(task.clone());

        self.p
            .local_task_queue
            .borrow_mut()
            .push_back(Task::downgrade(&task));

        JoinHandle::<T> {
            task: Some(task),
            done: false,
            _marker: PhantomData,
        }
    }

    fn spawn_impl_helper<T: 'static, F: Future<Output = T> + 'static>(&self, f: F) -> Task {
        let sender = self.p.sender.borrow().clone();

        let future_vtable =
            metadata::<dyn Future<Output = ()>>(std::ptr::null::<WrapperFuture<T, F>>());
        let value_vtable = metadata::<dyn Erased>(std::ptr::null::<SpawnValue<T>>());

        let (layout, value_offset) = Layout::new::<TaskHeader>()
            .extend(value_vtable.layout())
            .unwrap();
        let (layout, future_offset) = layout.extend(future_vtable.layout()).unwrap();
        let layout = layout.pad_to_align();

        let ring_fd = self.p.ioring.borrow().ring_fd;

        let task_header = TaskHeader {
            strong: SyncUnsafeCell::new(1),
            weak: AlignedAtomicU64(AtomicU64::new(1)),
            value_offset,
            future_offset,
            future_vtable,
            value_vtable,
            sender: Some(sender),
            ring_fd,
            ex: DanglingExecutor(Rc::into_raw(self.clone().p)),
            task_layout: layout,
            needs_wake: self.p.needs_wake.clone(),
            done: SyncUnsafeCell::new(false),
            next: DanglingTask(SyncUnsafeCell::new(ptr::null_mut())),
            prev: DanglingTask(SyncUnsafeCell::new(ptr::null_mut())),
        };

        let p = unsafe { std::alloc::alloc(layout) };
        assert!(!p.is_null());

        let wrapped = WrapperFuture {
            f,
            value: unsafe { p.add(value_offset).cast() },
        };

        let value = SpawnValue::<T> {
            t: None,
            waker: None,
        };

        unsafe { std::ptr::write(p.cast::<TaskHeader>(), task_header) };
        unsafe { std::ptr::write(p.add(value_offset).cast::<SpawnValue<T>>(), value) };
        unsafe { std::ptr::write(p.add(future_offset).cast::<WrapperFuture<T, F>>(), wrapped) };

        Task {
            p: NonNull::new(p).unwrap(),
            phantom: PhantomData,
        }
    }

    fn ring(&self) -> *mut io_uring {
        &raw mut *self.p.ioring.as_ptr()
    }
}

impl Clone for Executor {
    /// Clones the `Executor` by cloning the underlying `Rc`. Note, `Executor`
    /// participates in ownership of the same underlying data as the `IoContext`
    /// itself. All data is released when the `IoContext` and every `Executor`
    /// instance are destructed.
    fn clone(&self) -> Self {
        Self { p: self.p.clone() }
    }
}

//-----------------------------------------------------------------------------

pub(crate) struct FdImpl {
    ref_count: RefCount,
    ex: Executor,
    pub(crate) fd: i32,
    pub(crate) close_pending: bool,
    pub(crate) cancel_pending: bool,
    was_closed: bool,
    is_fixed: bool,
}

//-----------------------------------------------------------------------------

#[cfg(test)]
mod test {
    use std::mem::zeroed;

    use nix::libc::{ECANCELED, ETIME};

    use liburing_rs::{
        __kernel_timespec, io_uring, io_uring_cqe, io_uring_cqe_seen, io_uring_get_sqe,
        io_uring_prep_timeout, io_uring_prep_timeout_remove, io_uring_queue_exit,
        io_uring_queue_init, io_uring_submit_and_wait, io_uring_wait_cqe,
    };

    use crate::TaskHeader;

    fn send_only<T: Send>() {}
    fn sync_only<T: Sync>() {}

    #[test]
    fn is_task_header_send() {
        send_only::<TaskHeader>();
        sync_only::<TaskHeader>();
    }

    #[test]
    fn timeout_inline_submit_cancel() {
        // want to prove that timeouts and their removals are
        // processed inline with ring submission.
        // io_uring processes the SQ from left-to-right and if
        // the operations complete inline, we should see behavior
        // reflecting this
        // this is supposed to replicate a user abusing our Timer future's
        // usage of cancel-on-drop and also proves that a user can generate
        // any number of CQEs associated with our usea, and we must
        struct DropGuard {
            ring: *mut io_uring,
        }

        impl Drop for DropGuard {
            fn drop(&mut self) {
                unsafe { io_uring_queue_exit(self.ring) };
            }
        }

        unsafe {
            let mut ioring = zeroed::<io_uring>();
            let ring = &raw mut ioring;

            let ret = io_uring_queue_init(64, ring, 0);
            assert_eq!(ret, 0);

            let _guard = DropGuard { ring };

            let mut ts = __kernel_timespec {
                tv_sec: 1,
                tv_nsec: 0,
            };

            {
                let sqe = io_uring_get_sqe(ring);
                io_uring_prep_timeout(sqe, &raw mut ts, 0, 0);
                (*sqe).user_data = 1;
            }

            {
                let sqe = io_uring_get_sqe(ring);
                io_uring_prep_timeout_remove(sqe, 1, 0);
                (*sqe).user_data = 2;
            }

            {
                let sqe = io_uring_get_sqe(ring);
                io_uring_prep_timeout(sqe, &raw mut ts, 0, 0);
                (*sqe).user_data = 1;
            }

            {
                let sqe = io_uring_get_sqe(ring);
                io_uring_prep_timeout_remove(sqe, 1, 0);
                (*sqe).user_data = 3;
            }

            {
                let sqe = io_uring_get_sqe(ring);
                io_uring_prep_timeout(sqe, &raw mut ts, 0, 0);
                (*sqe).user_data = 1;
            }

            io_uring_submit_and_wait(ring, 1);

            let mut cqe = std::ptr::null_mut::<io_uring_cqe>();

            {
                io_uring_wait_cqe(ring, &raw mut cqe);
                assert_eq!((*cqe).user_data, 2);
                assert_eq!((*cqe).res, 0);
                io_uring_cqe_seen(ring, cqe);
            }

            {
                io_uring_wait_cqe(ring, &raw mut cqe);
                assert_eq!((*cqe).user_data, 3);
                assert_eq!((*cqe).res, 0);
                io_uring_cqe_seen(ring, cqe);
            }

            {
                io_uring_wait_cqe(ring, &raw mut cqe);
                assert_eq!((*cqe).user_data, 1);
                assert_eq!(-(*cqe).res, ECANCELED);
                io_uring_cqe_seen(ring, cqe);
            }

            {
                io_uring_wait_cqe(ring, &raw mut cqe);
                assert_eq!((*cqe).user_data, 1);
                assert_eq!(-(*cqe).res, ECANCELED);
                io_uring_cqe_seen(ring, cqe);
            }

            {
                io_uring_wait_cqe(ring, &raw mut cqe);
                assert_eq!((*cqe).user_data, 1);
                assert_eq!(-(*cqe).res, ETIME);
                io_uring_cqe_seen(ring, cqe);
            }
        }
    }
}
