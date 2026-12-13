// Copyright 2026 Christian Mazakas
// Distributed under the Boost Software License, Version 1.0. (See accompanying
// file LICENSE.txt or copy at http://www.boost.org/LICENSE_1_0.txt)

//! The filesystem module, responsible for allowing users to open files and
//! read/write them.

use crate::{
    Executor, FdImpl, FixedBuf, OpType, RefCount, add_obj_ref, add_op_ref,
    common::{CancelFuture, CloseFuture, ErasedBuf, make_range},
    get_sqe, make_io_uring_op, release_impl, release_obj,
};
use liburing_rs::{
    IORING_FILE_INDEX_ALLOC, IOSQE_CQE_SKIP_SUCCESS, IOSQE_FIXED_FILE, io_uring_prep_cancel64,
    io_uring_prep_close_direct, io_uring_prep_open_direct, io_uring_prep_read,
    io_uring_prep_read_fixed, io_uring_prep_write, io_uring_prep_write_fixed,
    io_uring_sqe_set_data64, io_uring_sqe_set_flags,
};
use nix::{
    errno::Errno,
    libc::{O_CREAT, O_DIRECT, O_RDWR, S_IRGRP, S_IROTH, S_IRUSR, S_IWGRP, S_IWUSR},
};
use slotmap::{DefaultKey, Key, KeyData};
use std::{
    alloc::Layout,
    ffi::CString,
    marker::PhantomData,
    mem::offset_of,
    ops::RangeBounds,
    os::unix::ffi::OsStrExt,
    path::Path,
    pin::Pin,
    ptr::{self, NonNull},
    result::Result,
    task::Poll,
};

//-----------------------------------------------------------------------------

pub(crate) struct FileImpl {
    pub(crate) fd_impl: FdImpl,
    write_pending: bool,
    read_pending: u64,
}

impl Drop for FileImpl {
    fn drop(&mut self) {
        if self.fd_impl.fd >= 0 {
            let fd = self.fd_impl.fd.try_into().unwrap();

            let sqe = get_sqe(&self.fd_impl.ex);
            unsafe { io_uring_prep_close_direct(sqe, fd) };
            unsafe { io_uring_sqe_set_data64(sqe, 0) };
            unsafe { io_uring_sqe_set_flags(sqe, IOSQE_CQE_SKIP_SUCCESS) };
        }
    }
}
//-----------------------------------------------------------------------------

/// An owning structure to a file handle that uses a direct descriptor. Can be
/// cloned.
#[derive(Debug)]
pub struct File {
    p: NonNull<FileImpl>,
}

impl File {
    /// Open the file at the provided `path`. This function will create the file
    /// if it does not already exist, and it grants read and write permission
    /// (equivalent to `S_IRUSR | S_IWUSR | S_IWGRP | S_IRGRP | S_IROTH`).
    pub fn open(
        ex: &Executor, path: impl AsRef<Path>,
    ) -> impl Future<Output = Result<File, nix::Error>> + 'static {
        let ex = ex.clone();

        let path = CString::new(path.as_ref().as_os_str().as_bytes()).unwrap();
        let op = make_io_uring_op(
            ptr::null_mut(),
            OpType::FileOpen {
                path,
                o_direct: false,
            },
        );

        let key = ex.p.io_ops.borrow_mut().insert(op, &ex);

        OpenFuture {
            completed: false,
            op: Some(key.data().as_ffi()),
            ex,
        }
    }

    /// Open the file at the provided `path`. This function will create the file
    /// if it does not already exist, and it grants read and write permission
    /// (equivalent to `S_IRUSR | S_IWUSR | S_IWGRP | S_IRGRP | S_IROTH`).
    ///
    /// This function opens the file using `O_DIRECT`, which enables the
    /// kernel's page cache to be bypassed for file reads and writes under
    /// certain conditions.
    ///
    /// Some filesystems will reject read and write operations that are not
    /// properly aligned to the device's block size and will instead return
    /// EINVAL.
    pub fn open_direct(
        ex: &Executor, path: impl AsRef<Path>,
    ) -> impl Future<Output = Result<File, nix::Error>> + 'static {
        let ex = ex.clone();

        let path = CString::new(path.as_ref().as_os_str().as_bytes()).unwrap();
        let op = make_io_uring_op(
            ptr::null_mut(),
            OpType::FileOpen {
                path,
                o_direct: true,
            },
        );

        let key = ex.p.io_ops.borrow_mut().insert(op, &ex);

        OpenFuture {
            completed: false,
            op: Some(key.data().as_ffi()),
            ex,
        }
    }

    /// Write a portion of the provided [`FixedBuf`] specified by `range` at the
    /// supplied offset into the underlying file.
    ///
    /// This function is used for performing incremental writes of a large
    /// buffer.
    ///
    /// For files opened with [`open_direct`](crate::fs::File::open_direct),
    /// the `offset` and `range` must form a subspan aligned to the underlying
    /// storage device's block size otherwise `EINVAL` will be returned.
    ///
    /// Returns a tuple containing a Result of either bytes written or an error,
    /// along with the buffer originally used by the request.
    pub async fn write_subspan_at_fixed<R: RangeBounds<usize>>(
        &self, range: R, buf: FixedBuf, offset: u64,
    ) -> (Result<usize, nix::Error>, FixedBuf) {
        let file_impl = unsafe { &mut *self.p.as_ptr() };
        assert!(!file_impl.write_pending, "A write is already pending.");
        assert_eq!(
            file_impl.read_pending, 0,
            "A read and a write cannot be scheduled concurrently."
        );
        file_impl.write_pending = true;

        let subspan = make_range(range, buf.len());

        let ref_count = unsafe {
            self.p
                .as_ptr()
                .cast::<u8>()
                .add(offset_of!(FileImpl, fd_impl.ref_count))
                .cast()
        };

        let key = file_impl.fd_impl.ex.p.io_ops.borrow_mut().insert(
            make_io_uring_op(
                ref_count,
                OpType::FileWriteFixed {
                    buf: Some(buf),
                    subspan,
                    offset,
                },
            ),
            &file_impl.fd_impl.ex,
        );

        WriteFixedFuture(WriteFutureImpl {
            file: self,
            completed: false,
            op: Some(key.data().as_ffi()),
        })
        .await
    }

    /// Write the contents of the supplied [`FixedBuf`] at the supplied offset
    /// into the underlying file.
    ///
    /// For files opened with [`open_direct`](crate::fs::File::open_direct),
    /// the `offset` and `range` must form a subspan aligned to the underlying
    /// storage device's block size otherwise `EINVAL` will be returned.
    ///
    /// Returns a tuple containing a Result of either bytes written or an error,
    /// along with the buffer originally used by the request.
    pub async fn write_at_fixed(
        &self, buf: FixedBuf, offset: u64,
    ) -> (Result<usize, nix::Error>, FixedBuf) {
        self.write_subspan_at_fixed(.., buf, offset).await
    }

    /// Write the contents of the subspan specified by `range` of the supplied
    /// [`FixedBuf`] at the supplied offset into the underlying file.
    ///
    /// For files opened with [`open_direct`](crate::fs::File::open_direct),
    /// the `offset` and `range` must form a subspan aligned to the underlying
    /// storage device's block size otherwise `EINVAL` will be returned.
    ///
    /// Returns a tuple containing a Result of either bytes written or an error,
    /// along with the buffer originally used by the request.
    pub async fn write_subspan_at<R: RangeBounds<usize>>(
        &self, range: R, buf: Vec<u8>, offset: u64,
    ) -> (Result<usize, nix::Error>, Vec<u8>) {
        let file_impl = unsafe { &mut *self.p.as_ptr() };
        assert!(!file_impl.write_pending, "A write is already pending.");
        assert_eq!(
            file_impl.read_pending, 0,
            "A read and a write cannot be scheduled concurrently."
        );
        file_impl.write_pending = true;

        let subspan = make_range(range, buf.len());

        let ref_count = unsafe {
            self.p
                .as_ptr()
                .cast::<u8>()
                .add(offset_of!(FileImpl, fd_impl.ref_count))
                .cast()
        };

        let key = file_impl.fd_impl.ex.p.io_ops.borrow_mut().insert(
            make_io_uring_op(
                ref_count,
                OpType::FileWrite {
                    buf,
                    subspan,
                    offset,
                },
            ),
            &file_impl.fd_impl.ex,
        );

        WriteFuture(WriteFutureImpl {
            file: self,
            completed: false,
            op: Some(key.data().as_ffi()),
        })
        .await
    }

    /// Write the contents of `buf` into the underlying file at the supplied
    /// offset.
    ///
    /// For files opened with [`open_direct`](crate::fs::File::open_direct),
    /// the `offset` must be aligned to the underlying storage device's block
    /// size otherwise `EINVAL` will be returned.
    ///
    /// Returns a tuple containing a Result of either bytes written or an error,
    /// along with the buffer originally used by the request.
    pub async fn write_at(
        &self, buf: Vec<u8>, offset: u64,
    ) -> (Result<usize, nix::Error>, Vec<u8>) {
        self.write_subspan_at(.., buf, offset).await
    }

    /// Read the contents of the file into a subset of the [`FixedBuf`]
    /// specified by `range`, starting from the provided offset into the file.
    ///
    /// For files opened with [`open_direct`](crate::fs::File::open_direct),
    /// the `offset` must be aligned to the underlying storage device's block
    /// size otherwise `EINVAL` will be returned.
    ///
    /// Returns a tuple containing a Result of either bytes written or an error,
    /// along with the buffer originally used by the request.
    pub async fn read_subspan_at_fixed<R: RangeBounds<usize>>(
        &self, range: R, buf: FixedBuf, offset: u64,
    ) -> (Result<usize, nix::Error>, FixedBuf) {
        let file_impl = unsafe { &mut *self.p.as_ptr() };
        assert!(
            !file_impl.write_pending,
            "A read and write to the same file cannot be concurrent."
        );
        file_impl.read_pending += 1;

        let subspan = make_range(range, buf.len());

        let ref_count = unsafe {
            self.p
                .as_ptr()
                .cast::<u8>()
                .add(offset_of!(FileImpl, fd_impl.ref_count))
                .cast()
        };

        let key = file_impl.fd_impl.ex.p.io_ops.borrow_mut().insert(
            make_io_uring_op(
                ref_count,
                OpType::FileReadFixed {
                    buf: Some(buf),
                    subspan,
                    offset,
                },
            ),
            &file_impl.fd_impl.ex,
        );

        ReadFutureFixed(ReadFutureImpl {
            file: self,
            completed: false,
            op: Some(key.data().as_ffi()),
        })
        .await
    }

    /// Read the contents of the file into the [`FixedBuf`], starting from the
    /// provided offset into the file.
    ///
    /// For files opened with [`open_direct`](crate::fs::File::open_direct),
    /// the `offset` must be aligned to the underlying storage device's block
    /// size otherwise `EINVAL` will be returned.
    ///
    /// Returns a tuple containing a Result of either bytes written or an error,
    /// along with the buffer originally used by the request.
    pub async fn read_at_fixed(
        &self, buf: FixedBuf, offset: u64,
    ) -> (Result<usize, nix::Error>, FixedBuf) {
        self.read_subspan_at_fixed(.., buf, offset).await
    }

    /// Read the contents of the file into a subset of the provided buffer
    /// specified by `range`, starting from the specified offset of the file.
    ///
    /// For files opened with [`open_direct`](crate::fs::File::open_direct),
    /// the `offset` must be aligned to the underlying storage device's block
    /// size otherwise `EINVAL` will be returned.
    ///
    /// Returns a tuple containing a Result of either bytes written or an error,
    /// along with the buffer originally used by the request.
    pub async fn read_subspan_at<R: RangeBounds<usize>>(
        &self, range: R, buf: Vec<u8>, offset: u64,
    ) -> (Result<usize, nix::Error>, Vec<u8>) {
        let file_impl = unsafe { &mut *self.p.as_ptr() };
        assert!(
            !file_impl.write_pending,
            "A read and write to the same file cannot be concurrent."
        );
        file_impl.read_pending += 1;

        let subspan = make_range(range, buf.len());

        let ref_count = unsafe {
            self.p
                .as_ptr()
                .cast::<u8>()
                .add(offset_of!(FileImpl, fd_impl.ref_count))
                .cast()
        };

        let key = file_impl.fd_impl.ex.p.io_ops.borrow_mut().insert(
            make_io_uring_op(
                ref_count,
                OpType::FileRead {
                    buf,
                    subspan,
                    offset,
                },
            ),
            &file_impl.fd_impl.ex,
        );

        ReadFuture(ReadFutureImpl {
            file: self,
            completed: false,
            op: Some(key.data().as_ffi()),
        })
        .await
    }

    /// Read the contents of the file into the provided buffer, starting from
    /// the specified offset of the file.
    ///
    /// For files opened with [`open_direct`](crate::fs::File::open_direct),
    /// the `offset` must be aligned to the underlying storage device's block
    /// size otherwise `EINVAL` will be returned.
    ///
    /// Returns a tuple containing a Result of either bytes written or an error,
    /// along with the buffer originally used by the request.
    pub async fn read_at(&self, buf: Vec<u8>, offset: u64) -> (Result<usize, nix::Error>, Vec<u8>) {
        self.read_subspan_at(.., buf, offset).await
    }

    /// Unreliably schedule a cancellation of all the active I/O operations
    /// associated with this file. In general, most file I/O cannot be cancelled
    /// but in certain cases, it will succeed.
    pub async fn cancel(&self) -> Result<(), nix::Error> {
        assert!(unsafe { !(*self.p.as_ptr()).fd_impl.cancel_pending });

        let file_impl = unsafe { &mut *self.p.as_ptr() };
        file_impl.fd_impl.cancel_pending = true;

        let fd_impl = unsafe {
            self.p
                .as_ptr()
                .cast::<u8>()
                .add(offset_of!(FileImpl, fd_impl))
                .cast()
        };

        let ref_count = unsafe {
            self.p
                .as_ptr()
                .cast::<u8>()
                .add(offset_of!(FileImpl, fd_impl.ref_count))
                .cast()
        };

        let key = file_impl
            .fd_impl
            .ex
            .p
            .io_ops
            .borrow_mut()
            .insert(make_io_uring_op(ref_count, OpType::FdCancel), &file_impl.fd_impl.ex);

        CancelFuture {
            fd_impl,
            completed: false,
            op: Some(key.data().as_ffi()),
            _m: PhantomData,
        }
        .await
    }

    /// Schedule a close of the underlying fd.
    pub async fn close(&self) -> Result<(), nix::Error> {
        assert!(unsafe { !(*self.p.as_ptr()).fd_impl.close_pending });

        let file_impl = unsafe { &mut *self.p.as_ptr() };
        file_impl.fd_impl.close_pending = true;

        let fd_impl = unsafe {
            self.p
                .as_ptr()
                .cast::<u8>()
                .add(offset_of!(FileImpl, fd_impl))
                .cast()
        };

        let ref_count = unsafe {
            self.p
                .as_ptr()
                .cast::<u8>()
                .add(offset_of!(FileImpl, fd_impl.ref_count))
                .cast()
        };

        let key = file_impl
            .fd_impl
            .ex
            .p
            .io_ops
            .borrow_mut()
            .insert(make_io_uring_op(ref_count, OpType::FdClose), &file_impl.fd_impl.ex);

        CloseFuture {
            fd_impl,
            completed: false,
            op: Some(key.data().as_ffi()),
            _m: PhantomData,
        }
        .await
    }

    #[must_use]
    fn new(ex: &Executor, fd: i32) -> File {
        let ex = ex.clone();
        let layout = Layout::new::<FileImpl>();
        let p;

        {
            let ptr = NonNull::new(unsafe { std::alloc::alloc(layout) }).unwrap();

            let ref_count = RefCount {
                obj_count: 1,
                op_count: 0,
                release_impl: release_impl::<FileImpl>,
                obj: ptr.as_ptr(),
            };

            let file_impl = FileImpl {
                fd_impl: FdImpl {
                    ref_count,
                    ex,
                    fd,
                    close_pending: false,
                    cancel_pending: false,
                    was_closed: false,
                    is_fixed: true,
                },
                write_pending: false,
                read_pending: 0,
            };

            p = ptr.cast::<FileImpl>();
            unsafe { std::ptr::write(p.as_ptr(), file_impl) };
        }

        File { p }
    }
}

impl Drop for File {
    fn drop(&mut self) {
        let rc = unsafe { &raw mut (*self.p.as_ptr()).fd_impl.ref_count };
        unsafe { release_obj(rc) };
    }
}

impl Clone for File {
    fn clone(&self) -> Self {
        let rc = unsafe { &raw mut (*self.p.as_ptr()).fd_impl.ref_count };
        unsafe { add_obj_ref(rc) };
        Self { p: self.p }
    }
}

//-----------------------------------------------------------------------------

struct OpenFuture {
    completed: bool,
    op: Option<u64>,
    ex: Executor,
}

impl Future for OpenFuture {
    type Output = Result<File, nix::Error>;

    #[inline]
    fn poll(
        mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        assert!(!self.completed);

        let ex = self.ex.clone();

        let key_data = self.op.unwrap();
        let key = DefaultKey::from(KeyData::from_ffi(key_data));
        let mut io_ops = ex.p.io_ops.borrow_mut();
        let op = io_ops.get_mut(key).unwrap();

        match (op.initiated, op.done) {
            (false, true) => unreachable!(),
            (true, false) => {
                op.local_waker = Some(cx.local_waker().clone());
                Poll::Pending
            }
            (false, false) => {
                let user_data = key_data;

                let sqe = get_sqe(&ex);

                let OpType::FileOpen { ref path, o_direct } = op.op_type else {
                    unreachable!()
                };

                let mut flags = O_RDWR | O_CREAT;
                if o_direct {
                    flags |= O_DIRECT;
                }

                unsafe {
                    io_uring_prep_open_direct(
                        sqe,
                        path.as_ptr(),
                        flags,
                        S_IRUSR | S_IWUSR | S_IWGRP | S_IRGRP | S_IROTH,
                        IORING_FILE_INDEX_ALLOC as _,
                    );
                }

                unsafe { io_uring_sqe_set_data64(sqe, user_data) };

                op.local_waker = Some(cx.local_waker().clone());
                op.initiated = true;
                Poll::Pending
            }
            (true, true) => {
                self.completed = true;

                let res = op.res;
                if res < 0 {
                    Poll::Ready(Err(Errno::from_raw(-res)))
                } else {
                    let fd = res;
                    drop(io_ops);
                    Poll::Ready(Ok(File::new(&ex, fd)))
                }
            }
        }
    }
}

impl Drop for OpenFuture {
    fn drop(&mut self) {
        let op_key = self.op.unwrap();
        let key = DefaultKey::from(KeyData::from_ffi(op_key));

        let mut borrow_guard = self.ex.p.io_ops.borrow_mut();
        let io_ops = &mut *borrow_guard;
        let op = io_ops.get_mut(key).unwrap();

        if op.initiated && !op.done {
            op.eager_dropped = true;

            let sqe = get_sqe(&self.ex);
            unsafe { io_uring_prep_cancel64(sqe, op_key, 0) };
            unsafe { io_uring_sqe_set_data64(sqe, 0) };
            unsafe { io_uring_sqe_set_flags(sqe, IOSQE_CQE_SKIP_SUCCESS) };

            return;
        }

        if op.initiated && op.done && !self.completed && op.res >= 0 {
            let sqe = get_sqe(&self.ex);
            let fd = op.res as _;
            unsafe { io_uring_prep_close_direct(sqe, fd) };
            unsafe { io_uring_sqe_set_data64(sqe, 0) };
            unsafe { io_uring_sqe_set_flags(sqe, IOSQE_CQE_SKIP_SUCCESS) };
        }

        io_ops.remove(key).unwrap();
    }
}

//-----------------------------------------------------------------------------

struct WriteFutureImpl<'a> {
    file: &'a File,
    completed: bool,
    op: Option<u64>,
}

impl WriteFutureImpl<'_> {
    #[inline]
    fn poll_impl_optype(
        mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>,
    ) -> Poll<(Result<usize, nix::Error>, ErasedBuf)> {
        assert!(!self.completed);
        let file_impl = unsafe { &mut *self.file.p.as_ptr() };

        let key_data = self.op.unwrap();
        let key = DefaultKey::from(KeyData::from_ffi(key_data));
        let io_ops = &mut *file_impl.fd_impl.ex.p.io_ops.borrow_mut();
        let op = io_ops.get_mut(key).unwrap();

        let user_data = key_data;

        match (op.initiated, op.done) {
            (false, true) => unreachable!(),
            (true, false) => {
                op.local_waker = Some(cx.local_waker().clone());
                Poll::Pending
            }
            (true, true) => {
                self.completed = true;
                let res = op.res;

                if let OpType::FileWrite { ref mut buf, .. } = op.op_type {
                    return if res < 0 {
                        Poll::Ready((
                            Err(Errno::from_raw(-res)),
                            ErasedBuf::Vec(std::mem::take(buf)),
                        ))
                    } else {
                        Poll::Ready((Ok(op.res as _), ErasedBuf::Vec(std::mem::take(buf))))
                    };
                }

                if let OpType::FileWriteFixed { ref mut buf, .. } = op.op_type {
                    return if res < 0 {
                        Poll::Ready((
                            Err(Errno::from_raw(-res)),
                            ErasedBuf::FixedBuf(buf.take().unwrap()),
                        ))
                    } else {
                        Poll::Ready((Ok(op.res as _), ErasedBuf::FixedBuf(buf.take().unwrap())))
                    };
                }

                unreachable!()
            }
            (false, false) => {
                let (OpType::FileWrite { subspan, .. } | OpType::FileWriteFixed { subspan, .. }) =
                    op.op_type
                else {
                    unreachable!()
                };

                let sqe = get_sqe(&file_impl.fd_impl.ex);

                let fd = file_impl.fd_impl.fd;

                if let OpType::FileWrite {
                    ref mut buf,
                    offset,
                    ..
                } = op.op_type
                {
                    unsafe {
                        io_uring_prep_write(
                            sqe,
                            fd,
                            buf.as_ptr().add(subspan.start).cast(),
                            (subspan.end - subspan.start).try_into().unwrap(),
                            offset,
                        );
                    }
                } else if let OpType::FileWriteFixed {
                    ref mut buf,
                    offset,
                    ..
                } = op.op_type
                {
                    let buf = buf.as_mut().unwrap();
                    unsafe {
                        io_uring_prep_write_fixed(
                            sqe,
                            fd,
                            buf.as_ptr().add(subspan.start).cast(),
                            (subspan.end - subspan.start).try_into().unwrap(),
                            offset,
                            buf.buf_idx as _,
                        );
                    }
                } else {
                    unreachable!()
                }

                unsafe { io_uring_sqe_set_flags(sqe, IOSQE_FIXED_FILE) };
                unsafe { io_uring_sqe_set_data64(sqe, user_data) };
                unsafe { add_op_ref(&raw mut file_impl.fd_impl.ref_count) };

                op.local_waker = Some(cx.local_waker().clone());
                op.initiated = true;
                Poll::Pending
            }
        }
    }
}

impl Drop for WriteFutureImpl<'_> {
    fn drop(&mut self) {
        let file_impl = unsafe { &mut *self.file.p.as_ptr() };
        file_impl.write_pending = false;

        let ref_count = unsafe {
            self.file
                .p
                .as_ptr()
                .cast::<u8>()
                .add(offset_of!(FileImpl, fd_impl.ref_count))
                .cast()
        };

        let key_data = self.op.unwrap();
        let key = DefaultKey::from(KeyData::from_ffi(key_data));
        let io_ops = &mut *file_impl.fd_impl.ex.p.io_ops.borrow_mut();
        let op = io_ops.get_mut(key).unwrap();

        if op.initiated && !op.done {
            op.eager_dropped = true;
            op.local_waker = None;

            let key = io_ops
                .insert(make_io_uring_op(ref_count, OpType::DropCancel), &file_impl.fd_impl.ex);

            let sqe = get_sqe(&file_impl.fd_impl.ex);
            let user_data = key.data().as_ffi();
            unsafe { io_uring_prep_cancel64(sqe, key_data, 0) };
            unsafe { io_uring_sqe_set_data64(sqe, user_data) };
            unsafe { add_op_ref(ref_count) };
        } else {
            io_ops.remove(key).unwrap();
        }
    }
}

//-----------------------------------------------------------------------------

struct WriteFuture<'a>(WriteFutureImpl<'a>);

impl Future for WriteFuture<'_> {
    type Output = (Result<usize, nix::Error>, Vec<u8>);

    #[inline]
    fn poll(
        mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>,
    ) -> Poll<Self::Output> {
        match Pin::new(&mut self.0).poll_impl_optype(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready((n, erased_buf)) => {
                let ErasedBuf::Vec(buf) = erased_buf else {
                    unreachable!()
                };
                Poll::Ready((n, buf))
            }
        }
    }
}

struct WriteFixedFuture<'a>(WriteFutureImpl<'a>);

impl Future for WriteFixedFuture<'_> {
    type Output = (Result<usize, nix::Error>, FixedBuf);

    #[inline]
    fn poll(
        mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>,
    ) -> Poll<Self::Output> {
        match Pin::new(&mut self.0).poll_impl_optype(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready((n, erased_buf)) => {
                let ErasedBuf::FixedBuf(buf) = erased_buf else {
                    unreachable!()
                };
                Poll::Ready((n, buf))
            }
        }
    }
}

//-----------------------------------------------------------------------------

struct ReadFutureImpl<'a> {
    file: &'a File,
    completed: bool,
    op: Option<u64>,
}

impl ReadFutureImpl<'_> {
    #[inline]
    fn poll_impl_optype(
        mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>,
    ) -> Poll<(Result<usize, nix::Error>, ErasedBuf)> {
        assert!(!self.completed);
        let file_impl = unsafe { &mut *self.file.p.as_ptr() };

        let key_data = self.op.unwrap();
        let key = DefaultKey::from(KeyData::from_ffi(key_data));
        let io_ops = &mut *file_impl.fd_impl.ex.p.io_ops.borrow_mut();
        let op = io_ops.get_mut(key).unwrap();

        let user_data = key_data;

        match (op.initiated, op.done) {
            (false, true) => unreachable!(),
            (true, false) => {
                op.local_waker = Some(cx.local_waker().clone());
                Poll::Pending
            }
            (true, true) => {
                self.completed = true;

                let res = op.res;

                if let OpType::FileRead { ref mut buf, .. } = op.op_type {
                    return if res < 0 {
                        Poll::Ready((
                            Err(Errno::from_raw(-res)),
                            ErasedBuf::Vec(std::mem::take(buf)),
                        ))
                    } else {
                        Poll::Ready((Ok(op.res as _), ErasedBuf::Vec(std::mem::take(buf))))
                    };
                }

                if let OpType::FileReadFixed { ref mut buf, .. } = op.op_type {
                    return if res < 0 {
                        Poll::Ready((
                            Err(Errno::from_raw(-res)),
                            ErasedBuf::FixedBuf(buf.take().unwrap()),
                        ))
                    } else {
                        Poll::Ready((Ok(op.res as _), ErasedBuf::FixedBuf(buf.take().unwrap())))
                    };
                }

                unreachable!()
            }
            (false, false) => {
                let (OpType::FileRead { subspan, .. } | OpType::FileReadFixed { subspan, .. }) =
                    op.op_type
                else {
                    unreachable!()
                };

                let sqe = get_sqe(&file_impl.fd_impl.ex);
                let fd = file_impl.fd_impl.fd;

                if let OpType::FileRead {
                    ref mut buf,
                    offset,
                    ..
                } = op.op_type
                {
                    unsafe {
                        io_uring_prep_read(
                            sqe,
                            fd,
                            buf.as_mut_ptr().add(subspan.start).cast(),
                            (subspan.end - subspan.start).try_into().unwrap(),
                            offset,
                        );
                    }
                } else if let OpType::FileReadFixed {
                    ref mut buf,
                    offset,
                    ..
                } = op.op_type
                {
                    let buf = buf.as_mut().unwrap();
                    unsafe {
                        io_uring_prep_read_fixed(
                            sqe,
                            fd,
                            buf.as_mut_ptr().add(subspan.start).cast(),
                            (subspan.end - subspan.start).try_into().unwrap(),
                            offset,
                            buf.buf_idx as _,
                        );
                    }
                } else {
                    unreachable!()
                }

                unsafe { io_uring_sqe_set_flags(sqe, IOSQE_FIXED_FILE) };
                unsafe { io_uring_sqe_set_data64(sqe, user_data) };
                unsafe { add_op_ref(&raw mut file_impl.fd_impl.ref_count) };

                op.local_waker = Some(cx.local_waker().clone());
                op.initiated = true;
                Poll::Pending
            }
        }
    }
}

impl Drop for ReadFutureImpl<'_> {
    fn drop(&mut self) {
        let file_impl = unsafe { &mut *self.file.p.as_ptr() };
        file_impl.read_pending -= 1;

        let ref_count = unsafe {
            self.file
                .p
                .as_ptr()
                .cast::<u8>()
                .add(offset_of!(FileImpl, fd_impl.ref_count))
                .cast()
        };

        let key_data = self.op.unwrap();
        let key = DefaultKey::from(KeyData::from_ffi(key_data));
        let io_ops = &mut *file_impl.fd_impl.ex.p.io_ops.borrow_mut();
        let op = io_ops.get_mut(key).unwrap();

        if op.initiated && !op.done {
            op.eager_dropped = true;
            op.local_waker = None;

            let key = io_ops
                .insert(make_io_uring_op(ref_count, OpType::DropCancel), &file_impl.fd_impl.ex);

            let sqe = get_sqe(&file_impl.fd_impl.ex);
            let user_data = key.data().as_ffi();
            unsafe { io_uring_prep_cancel64(sqe, key_data, 0) };
            unsafe { io_uring_sqe_set_data64(sqe, user_data) };
            unsafe { add_op_ref(ref_count) };
        } else {
            io_ops.remove(key).unwrap();
        }
    }
}

//-----------------------------------------------------------------------------

struct ReadFuture<'a>(ReadFutureImpl<'a>);

impl Future for ReadFuture<'_> {
    type Output = (Result<usize, nix::Error>, Vec<u8>);

    #[inline]
    fn poll(
        mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>,
    ) -> Poll<Self::Output> {
        match Pin::new(&mut self.0).poll_impl_optype(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready((n, erased_buf)) => {
                let ErasedBuf::Vec(buf) = erased_buf else {
                    unreachable!()
                };
                Poll::Ready((n, buf))
            }
        }
    }
}

struct ReadFutureFixed<'a>(ReadFutureImpl<'a>);

impl Future for ReadFutureFixed<'_> {
    type Output = (Result<usize, nix::Error>, FixedBuf);

    #[inline]
    fn poll(
        mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>,
    ) -> Poll<Self::Output> {
        match Pin::new(&mut self.0).poll_impl_optype(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready((n, erased_buf)) => {
                let ErasedBuf::FixedBuf(buf) = erased_buf else {
                    unreachable!()
                };
                Poll::Ready((n, buf))
            }
        }
    }
}
