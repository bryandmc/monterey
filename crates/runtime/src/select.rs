//! The `select!` macro for waiting on the first of multiple concurrent futures.
//!
//! Similar to Tokio's `select!`, this polls multiple futures concurrently within
//! a single task and returns the output of whichever completes first. Unselected
//! futures are dropped, which cancels any in-flight I/O via their `Drop` impls.
//!
//! # Fairness
//!
//! By default, `select!` rotates the polling order each time it is polled,
//! ensuring that no single branch starves the others. Use `biased;` as the
//! first token to poll branches in declaration order instead.

use std::cell::Cell;

/// Rotating counter for fair-mode branch ordering.
///
/// Each call returns a different start index, cycling through 0..n.
/// This is intentionally simple — no RNG, just a thread-local counter.
#[doc(hidden)]
#[inline]
pub fn __select_start(n: u32) -> u32 {
    thread_local! {
        static COUNTER: Cell<u32> = const { Cell::new(0) };
    }
    COUNTER.with(|c| {
        let val = c.get();
        c.set(val.wrapping_add(1));
        val % n
    })
}

/// Wait on multiple concurrent futures, returning when the first completes.
///
/// All branches must evaluate to the same type. Futures that lose the race
/// are dropped, cancelling any in-flight I/O.
///
/// # Syntax
///
/// ```ignore
/// monterey::select! {
///     val = some_future => val + 1,
///     msg = channel.recv() => handle(msg),
///     _ = sleep(Duration::from_secs(5)) => panic!("timeout"),
/// }
/// ```
///
/// ## Biased mode
///
/// Poll branches in declaration order (first branch gets priority):
///
/// ```ignore
/// monterey::select! {
///     biased;
///     val = high_priority_future => val,
///     val = low_priority_future => val,
/// }
/// ```
///
/// ## Preconditions
///
/// Disable a branch at runtime with `, if condition`:
///
/// ```ignore
/// monterey::select! {
///     msg = rx.recv(), if enabled => handle(msg),
///     _ = sleep(Duration::from_secs(1)) => check_timeouts(),
///     else => panic!("all branches disabled"),
/// }
/// ```
///
/// The `else` branch runs when all branches are either disabled or have
/// completed without matching their pattern. If omitted and this happens,
/// the macro panics.
#[macro_export]
macro_rules! select {
    (biased; $($tt:tt)*) => {
        $crate::__select_parse!(biased [] $($tt)*)
    };
    ($($tt:tt)*) => {
        $crate::__select_parse!(fair [] $($tt)*)
    };
}

/// TT-muncher that normalizes branches into `{ pat, fut, cond, body }` groups.
///
/// The `else` arm MUST come first — `$p:pat` cannot match the keyword `else`,
/// so we need to catch it as a literal token before any fragment specifier tries.
#[doc(hidden)]
#[macro_export]
macro_rules! __select_parse {
    // ── Else branch (must be first: `else` is a keyword, not a valid pattern) ─
    ($mode:ident [$($acc:tt)*] else => $b:expr $(,)?) => {
        $crate::__select_dispatch!($mode [$($acc)*] { $b })
    };
    // ── Last branch with precondition ───────────────────────────────────
    ($mode:ident [$($acc:tt)*] $p:pat = $f:expr, if $c:expr => $b:expr $(,)?) => {
        $crate::__select_dispatch!($mode [$($acc)* { $p, $f, $c, $b }] {
            panic!("all select! branches are disabled; consider adding an `else` branch")
        })
    };
    // ── Last branch without precondition ────────────────────────────────
    ($mode:ident [$($acc:tt)*] $p:pat = $f:expr => $b:expr $(,)?) => {
        $crate::__select_dispatch!($mode [$($acc)* { $p, $f, true, $b }] {
            panic!("all select! branches are disabled; consider adding an `else` branch")
        })
    };
    // ── Branch with precondition, more to come ──────────────────────────
    ($mode:ident [$($acc:tt)*] $p:pat = $f:expr, if $c:expr => $b:expr, $($rest:tt)+) => {
        $crate::__select_parse!($mode [$($acc)* { $p, $f, $c, $b }] $($rest)+)
    };
    // ── Branch without precondition, more to come ───────────────────────
    ($mode:ident [$($acc:tt)*] $p:pat = $f:expr => $b:expr, $($rest:tt)+) => {
        $crate::__select_parse!($mode [$($acc)* { $p, $f, true, $b }] $($rest)+)
    };
}

/// Maps mode + branch count → start expression and dispatches to codegen.
#[doc(hidden)]
#[macro_export]
macro_rules! __select_dispatch {
    // 1 branch
    (biased [$b0:tt] $else_body:tt) => {
        $crate::__select_codegen!(0u32; $else_body; $b0)
    };
    (fair [$b0:tt] $else_body:tt) => {
        $crate::__select_codegen!($crate::__select_start(1u32); $else_body; $b0)
    };
    // 2 branches
    (biased [$b0:tt $b1:tt] $else_body:tt) => {
        $crate::__select_codegen!(0u32; $else_body; $b0 $b1)
    };
    (fair [$b0:tt $b1:tt] $else_body:tt) => {
        $crate::__select_codegen!($crate::__select_start(2u32); $else_body; $b0 $b1)
    };
    // 3 branches
    (biased [$b0:tt $b1:tt $b2:tt] $else_body:tt) => {
        $crate::__select_codegen!(0u32; $else_body; $b0 $b1 $b2)
    };
    (fair [$b0:tt $b1:tt $b2:tt] $else_body:tt) => {
        $crate::__select_codegen!($crate::__select_start(3u32); $else_body; $b0 $b1 $b2)
    };
    // 4 branches
    (biased [$b0:tt $b1:tt $b2:tt $b3:tt] $else_body:tt) => {
        $crate::__select_codegen!(0u32; $else_body; $b0 $b1 $b2 $b3)
    };
    (fair [$b0:tt $b1:tt $b2:tt $b3:tt] $else_body:tt) => {
        $crate::__select_codegen!($crate::__select_start(4u32); $else_body; $b0 $b1 $b2 $b3)
    };
    // 5 branches
    (biased [$b0:tt $b1:tt $b2:tt $b3:tt $b4:tt] $else_body:tt) => {
        $crate::__select_codegen!(0u32; $else_body; $b0 $b1 $b2 $b3 $b4)
    };
    (fair [$b0:tt $b1:tt $b2:tt $b3:tt $b4:tt] $else_body:tt) => {
        $crate::__select_codegen!($crate::__select_start(5u32); $else_body; $b0 $b1 $b2 $b3 $b4)
    };
    // 6 branches
    (biased [$b0:tt $b1:tt $b2:tt $b3:tt $b4:tt $b5:tt] $else_body:tt) => {
        $crate::__select_codegen!(0u32; $else_body; $b0 $b1 $b2 $b3 $b4 $b5)
    };
    (fair [$b0:tt $b1:tt $b2:tt $b3:tt $b4:tt $b5:tt] $else_body:tt) => {
        $crate::__select_codegen!($crate::__select_start(6u32); $else_body; $b0 $b1 $b2 $b3 $b4 $b5)
    };
    // 7 branches
    (biased [$b0:tt $b1:tt $b2:tt $b3:tt $b4:tt $b5:tt $b6:tt] $else_body:tt) => {
        $crate::__select_codegen!(0u32; $else_body; $b0 $b1 $b2 $b3 $b4 $b5 $b6)
    };
    (fair [$b0:tt $b1:tt $b2:tt $b3:tt $b4:tt $b5:tt $b6:tt] $else_body:tt) => {
        $crate::__select_codegen!($crate::__select_start(7u32); $else_body; $b0 $b1 $b2 $b3 $b4 $b5 $b6)
    };
    // 8 branches
    (biased [$b0:tt $b1:tt $b2:tt $b3:tt $b4:tt $b5:tt $b6:tt $b7:tt] $else_body:tt) => {
        $crate::__select_codegen!(0u32; $else_body; $b0 $b1 $b2 $b3 $b4 $b5 $b6 $b7)
    };
    (fair [$b0:tt $b1:tt $b2:tt $b3:tt $b4:tt $b5:tt $b6:tt $b7:tt] $else_body:tt) => {
        $crate::__select_codegen!($crate::__select_start(8u32); $else_body; $b0 $b1 $b2 $b3 $b4 $b5 $b6 $b7)
    };
    // 9 branches
    (biased [$b0:tt $b1:tt $b2:tt $b3:tt $b4:tt $b5:tt $b6:tt $b7:tt $b8:tt] $else_body:tt) => {
        $crate::__select_codegen!(0u32; $else_body; $b0 $b1 $b2 $b3 $b4 $b5 $b6 $b7 $b8)
    };
    (fair [$b0:tt $b1:tt $b2:tt $b3:tt $b4:tt $b5:tt $b6:tt $b7:tt $b8:tt] $else_body:tt) => {
        $crate::__select_codegen!($crate::__select_start(9u32); $else_body; $b0 $b1 $b2 $b3 $b4 $b5 $b6 $b7 $b8)
    };
    // 10 branches
    (biased [$b0:tt $b1:tt $b2:tt $b3:tt $b4:tt $b5:tt $b6:tt $b7:tt $b8:tt $b9:tt] $else_body:tt) => {
        $crate::__select_codegen!(0u32; $else_body; $b0 $b1 $b2 $b3 $b4 $b5 $b6 $b7 $b8 $b9)
    };
    (fair [$b0:tt $b1:tt $b2:tt $b3:tt $b4:tt $b5:tt $b6:tt $b7:tt $b8:tt $b9:tt] $else_body:tt) => {
        $crate::__select_codegen!($crate::__select_start(10u32); $else_body; $b0 $b1 $b2 $b3 $b4 $b5 $b6 $b7 $b8 $b9)
    };
    // 11 branches
    (biased [$b0:tt $b1:tt $b2:tt $b3:tt $b4:tt $b5:tt $b6:tt $b7:tt $b8:tt $b9:tt $b10:tt] $else_body:tt) => {
        $crate::__select_codegen!(0u32; $else_body; $b0 $b1 $b2 $b3 $b4 $b5 $b6 $b7 $b8 $b9 $b10)
    };
    (fair [$b0:tt $b1:tt $b2:tt $b3:tt $b4:tt $b5:tt $b6:tt $b7:tt $b8:tt $b9:tt $b10:tt] $else_body:tt) => {
        $crate::__select_codegen!($crate::__select_start(11u32); $else_body; $b0 $b1 $b2 $b3 $b4 $b5 $b6 $b7 $b8 $b9 $b10)
    };
    // 12 branches
    (biased [$b0:tt $b1:tt $b2:tt $b3:tt $b4:tt $b5:tt $b6:tt $b7:tt $b8:tt $b9:tt $b10:tt $b11:tt] $else_body:tt) => {
        $crate::__select_codegen!(0u32; $else_body; $b0 $b1 $b2 $b3 $b4 $b5 $b6 $b7 $b8 $b9 $b10 $b11)
    };
    (fair [$b0:tt $b1:tt $b2:tt $b3:tt $b4:tt $b5:tt $b6:tt $b7:tt $b8:tt $b9:tt $b10:tt $b11:tt] $else_body:tt) => {
        $crate::__select_codegen!($crate::__select_start(12u32); $else_body; $b0 $b1 $b2 $b3 $b4 $b5 $b6 $b7 $b8 $b9 $b10 $b11)
    };
}

/// Polls a single branch inside the select loop.
///
/// Checks done flag, evaluates precondition, polls future, matches pattern.
/// If the future completes and the pattern matches, returns early from the
/// enclosing `poll_fn`. If the future completes but the pattern doesn't
/// match, marks the branch as done (won't be polled again).
#[doc(hidden)]
#[macro_export]
macro_rules! __select_arm {
    ($cx:ident, $done:ident, $pending:ident, $fut:ident, $cond:expr, $pat:pat, $body:expr) => {
        if !$done && $cond {
            $pending += 1;
            if let ::core::task::Poll::Ready(_sel_out) =
                ::core::future::Future::poll($fut.as_mut(), $cx)
            {
                $done = true;
                $pending -= 1;
                #[allow(unreachable_patterns)]
                match _sel_out {
                    $pat => {
                        return ::core::task::Poll::Ready($body);
                    }
                    _ => {}
                }
            }
        }
    };
}

/// Code generation: pins futures on the stack and builds the `poll_fn` loop.
#[doc(hidden)]
#[macro_export]
macro_rules! __select_codegen {
    // ════════════════════════════════════════════════════════════════════
    // 1 branch
    // ════════════════════════════════════════════════════════════════════
    ($start:expr; $else_body:tt;
        { $p0:pat, $f0:expr, $c0:expr, $b0:expr }
    ) => {{
        let mut _sf0 = $f0;
        // SAFETY: future is stack-allocated and only accessed via Pin below.
        // The original binding is shadowed, preventing accidental moves.
        let mut _sf0 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf0) };
        let mut _sd0 = false;

        ::core::future::poll_fn(|_cx| {
            let mut _pending = 0u32;
            {
                $crate::__select_arm!(_cx, _sd0, _pending, _sf0, $c0, $p0, $b0);
            }
            if _pending == 0 {
                #[allow(unreachable_code)]
                return ::core::task::Poll::Ready($else_body);
            }
            ::core::task::Poll::Pending
        })
        .await
    }};

    // ════════════════════════════════════════════════════════════════════
    // 2 branches
    // ════════════════════════════════════════════════════════════════════
    ($start:expr; $else_body:tt;
        { $p0:pat, $f0:expr, $c0:expr, $b0:expr }
        { $p1:pat, $f1:expr, $c1:expr, $b1:expr }
    ) => {{
        let mut _sf0 = $f0;
        let mut _sf1 = $f1;
        let mut _sf0 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf0) };
        let mut _sf1 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf1) };
        let mut _sd0 = false;
        let mut _sd1 = false;
        // Evaluate start ONCE per select! invocation, not per re-poll.
        // Otherwise __select_start() advances the global counter on every
        // wake, creating unpredictable rotation patterns that can
        // systematically starve specific branches.
        let _start: u32 = $start;

        ::core::future::poll_fn(|_cx| {
            let mut _pending = 0u32;
            for _i in 0..2u32 {
                match _start.wrapping_add(_i) % 2 {
                    0 => {
                        $crate::__select_arm!(_cx, _sd0, _pending, _sf0, $c0, $p0, $b0);
                    }
                    1 => {
                        $crate::__select_arm!(_cx, _sd1, _pending, _sf1, $c1, $p1, $b1);
                    }
                    _ => unsafe { ::core::hint::unreachable_unchecked() },
                }
            }
            if _pending == 0 {
                #[allow(unreachable_code)]
                return ::core::task::Poll::Ready($else_body);
            }
            ::core::task::Poll::Pending
        })
        .await
    }};

    // ════════════════════════════════════════════════════════════════════
    // 3 branches
    // ════════════════════════════════════════════════════════════════════
    ($start:expr; $else_body:tt;
        { $p0:pat, $f0:expr, $c0:expr, $b0:expr }
        { $p1:pat, $f1:expr, $c1:expr, $b1:expr }
        { $p2:pat, $f2:expr, $c2:expr, $b2:expr }
    ) => {{
        let mut _sf0 = $f0;
        let mut _sf1 = $f1;
        let mut _sf2 = $f2;
        let mut _sf0 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf0) };
        let mut _sf1 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf1) };
        let mut _sf2 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf2) };
        let mut _sd0 = false;
        let mut _sd1 = false;
        let mut _sd2 = false;

        let _start: u32 = $start;
        ::core::future::poll_fn(|_cx| {
            let mut _pending = 0u32;
            for _i in 0..3u32 {
                match _start.wrapping_add(_i) % 3 {
                    0 => {
                        $crate::__select_arm!(_cx, _sd0, _pending, _sf0, $c0, $p0, $b0);
                    }
                    1 => {
                        $crate::__select_arm!(_cx, _sd1, _pending, _sf1, $c1, $p1, $b1);
                    }
                    2 => {
                        $crate::__select_arm!(_cx, _sd2, _pending, _sf2, $c2, $p2, $b2);
                    }
                    _ => unsafe { ::core::hint::unreachable_unchecked() },
                }
            }
            if _pending == 0 {
                #[allow(unreachable_code)]
                return ::core::task::Poll::Ready($else_body);
            }
            ::core::task::Poll::Pending
        })
        .await
    }};

    // ════════════════════════════════════════════════════════════════════
    // 4 branches
    // ════════════════════════════════════════════════════════════════════
    ($start:expr; $else_body:tt;
        { $p0:pat, $f0:expr, $c0:expr, $b0:expr }
        { $p1:pat, $f1:expr, $c1:expr, $b1:expr }
        { $p2:pat, $f2:expr, $c2:expr, $b2:expr }
        { $p3:pat, $f3:expr, $c3:expr, $b3:expr }
    ) => {{
        let mut _sf0 = $f0;
        let mut _sf1 = $f1;
        let mut _sf2 = $f2;
        let mut _sf3 = $f3;
        let mut _sf0 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf0) };
        let mut _sf1 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf1) };
        let mut _sf2 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf2) };
        let mut _sf3 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf3) };
        let mut _sd0 = false;
        let mut _sd1 = false;
        let mut _sd2 = false;
        let mut _sd3 = false;

        let _start: u32 = $start;
        ::core::future::poll_fn(|_cx| {
            let mut _pending = 0u32;
            for _i in 0..4u32 {
                match _start.wrapping_add(_i) % 4 {
                    0 => {
                        $crate::__select_arm!(_cx, _sd0, _pending, _sf0, $c0, $p0, $b0);
                    }
                    1 => {
                        $crate::__select_arm!(_cx, _sd1, _pending, _sf1, $c1, $p1, $b1);
                    }
                    2 => {
                        $crate::__select_arm!(_cx, _sd2, _pending, _sf2, $c2, $p2, $b2);
                    }
                    3 => {
                        $crate::__select_arm!(_cx, _sd3, _pending, _sf3, $c3, $p3, $b3);
                    }
                    _ => unsafe { ::core::hint::unreachable_unchecked() },
                }
            }
            if _pending == 0 {
                #[allow(unreachable_code)]
                return ::core::task::Poll::Ready($else_body);
            }
            ::core::task::Poll::Pending
        })
        .await
    }};

    // ════════════════════════════════════════════════════════════════════
    // 5 branches
    // ════════════════════════════════════════════════════════════════════
    ($start:expr; $else_body:tt;
        { $p0:pat, $f0:expr, $c0:expr, $b0:expr }
        { $p1:pat, $f1:expr, $c1:expr, $b1:expr }
        { $p2:pat, $f2:expr, $c2:expr, $b2:expr }
        { $p3:pat, $f3:expr, $c3:expr, $b3:expr }
        { $p4:pat, $f4:expr, $c4:expr, $b4:expr }
    ) => {{
        let mut _sf0 = $f0;
        let mut _sf1 = $f1;
        let mut _sf2 = $f2;
        let mut _sf3 = $f3;
        let mut _sf4 = $f4;
        let mut _sf0 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf0) };
        let mut _sf1 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf1) };
        let mut _sf2 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf2) };
        let mut _sf3 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf3) };
        let mut _sf4 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf4) };
        let mut _sd0 = false;
        let mut _sd1 = false;
        let mut _sd2 = false;
        let mut _sd3 = false;
        let mut _sd4 = false;

        let _start: u32 = $start;
        ::core::future::poll_fn(|_cx| {
            let mut _pending = 0u32;
            for _i in 0..5u32 {
                match _start.wrapping_add(_i) % 5 {
                    0 => {
                        $crate::__select_arm!(_cx, _sd0, _pending, _sf0, $c0, $p0, $b0);
                    }
                    1 => {
                        $crate::__select_arm!(_cx, _sd1, _pending, _sf1, $c1, $p1, $b1);
                    }
                    2 => {
                        $crate::__select_arm!(_cx, _sd2, _pending, _sf2, $c2, $p2, $b2);
                    }
                    3 => {
                        $crate::__select_arm!(_cx, _sd3, _pending, _sf3, $c3, $p3, $b3);
                    }
                    4 => {
                        $crate::__select_arm!(_cx, _sd4, _pending, _sf4, $c4, $p4, $b4);
                    }
                    _ => unsafe { ::core::hint::unreachable_unchecked() },
                }
            }
            if _pending == 0 {
                #[allow(unreachable_code)]
                return ::core::task::Poll::Ready($else_body);
            }
            ::core::task::Poll::Pending
        })
        .await
    }};

    // ════════════════════════════════════════════════════════════════════
    // 6 branches
    // ════════════════════════════════════════════════════════════════════
    ($start:expr; $else_body:tt;
        { $p0:pat, $f0:expr, $c0:expr, $b0:expr }
        { $p1:pat, $f1:expr, $c1:expr, $b1:expr }
        { $p2:pat, $f2:expr, $c2:expr, $b2:expr }
        { $p3:pat, $f3:expr, $c3:expr, $b3:expr }
        { $p4:pat, $f4:expr, $c4:expr, $b4:expr }
        { $p5:pat, $f5:expr, $c5:expr, $b5:expr }
    ) => {{
        let mut _sf0 = $f0;
        let mut _sf1 = $f1;
        let mut _sf2 = $f2;
        let mut _sf3 = $f3;
        let mut _sf4 = $f4;
        let mut _sf5 = $f5;
        let mut _sf0 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf0) };
        let mut _sf1 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf1) };
        let mut _sf2 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf2) };
        let mut _sf3 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf3) };
        let mut _sf4 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf4) };
        let mut _sf5 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf5) };
        let mut _sd0 = false;
        let mut _sd1 = false;
        let mut _sd2 = false;
        let mut _sd3 = false;
        let mut _sd4 = false;
        let mut _sd5 = false;

        let _start: u32 = $start;
        ::core::future::poll_fn(|_cx| {
            let mut _pending = 0u32;
            for _i in 0..6u32 {
                match _start.wrapping_add(_i) % 6 {
                    0 => {
                        $crate::__select_arm!(_cx, _sd0, _pending, _sf0, $c0, $p0, $b0);
                    }
                    1 => {
                        $crate::__select_arm!(_cx, _sd1, _pending, _sf1, $c1, $p1, $b1);
                    }
                    2 => {
                        $crate::__select_arm!(_cx, _sd2, _pending, _sf2, $c2, $p2, $b2);
                    }
                    3 => {
                        $crate::__select_arm!(_cx, _sd3, _pending, _sf3, $c3, $p3, $b3);
                    }
                    4 => {
                        $crate::__select_arm!(_cx, _sd4, _pending, _sf4, $c4, $p4, $b4);
                    }
                    5 => {
                        $crate::__select_arm!(_cx, _sd5, _pending, _sf5, $c5, $p5, $b5);
                    }
                    _ => unsafe { ::core::hint::unreachable_unchecked() },
                }
            }
            if _pending == 0 {
                #[allow(unreachable_code)]
                return ::core::task::Poll::Ready($else_body);
            }
            ::core::task::Poll::Pending
        })
        .await
    }};

    // ════════════════════════════════════════════════════════════════════
    // 7 branches
    // ════════════════════════════════════════════════════════════════════
    ($start:expr; $else_body:tt;
        { $p0:pat, $f0:expr, $c0:expr, $b0:expr }
        { $p1:pat, $f1:expr, $c1:expr, $b1:expr }
        { $p2:pat, $f2:expr, $c2:expr, $b2:expr }
        { $p3:pat, $f3:expr, $c3:expr, $b3:expr }
        { $p4:pat, $f4:expr, $c4:expr, $b4:expr }
        { $p5:pat, $f5:expr, $c5:expr, $b5:expr }
        { $p6:pat, $f6:expr, $c6:expr, $b6:expr }
    ) => {{
        let mut _sf0 = $f0;
        let mut _sf1 = $f1;
        let mut _sf2 = $f2;
        let mut _sf3 = $f3;
        let mut _sf4 = $f4;
        let mut _sf5 = $f5;
        let mut _sf6 = $f6;
        let mut _sf0 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf0) };
        let mut _sf1 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf1) };
        let mut _sf2 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf2) };
        let mut _sf3 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf3) };
        let mut _sf4 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf4) };
        let mut _sf5 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf5) };
        let mut _sf6 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf6) };
        let mut _sd0 = false;
        let mut _sd1 = false;
        let mut _sd2 = false;
        let mut _sd3 = false;
        let mut _sd4 = false;
        let mut _sd5 = false;
        let mut _sd6 = false;

        let _start: u32 = $start;
        ::core::future::poll_fn(|_cx| {
            let mut _pending = 0u32;
            for _i in 0..7u32 {
                match _start.wrapping_add(_i) % 7 {
                    0 => {
                        $crate::__select_arm!(_cx, _sd0, _pending, _sf0, $c0, $p0, $b0);
                    }
                    1 => {
                        $crate::__select_arm!(_cx, _sd1, _pending, _sf1, $c1, $p1, $b1);
                    }
                    2 => {
                        $crate::__select_arm!(_cx, _sd2, _pending, _sf2, $c2, $p2, $b2);
                    }
                    3 => {
                        $crate::__select_arm!(_cx, _sd3, _pending, _sf3, $c3, $p3, $b3);
                    }
                    4 => {
                        $crate::__select_arm!(_cx, _sd4, _pending, _sf4, $c4, $p4, $b4);
                    }
                    5 => {
                        $crate::__select_arm!(_cx, _sd5, _pending, _sf5, $c5, $p5, $b5);
                    }
                    6 => {
                        $crate::__select_arm!(_cx, _sd6, _pending, _sf6, $c6, $p6, $b6);
                    }
                    _ => unsafe { ::core::hint::unreachable_unchecked() },
                }
            }
            if _pending == 0 {
                #[allow(unreachable_code)]
                return ::core::task::Poll::Ready($else_body);
            }
            ::core::task::Poll::Pending
        })
        .await
    }};

    // ════════════════════════════════════════════════════════════════════
    // 8 branches
    // ════════════════════════════════════════════════════════════════════
    ($start:expr; $else_body:tt;
        { $p0:pat, $f0:expr, $c0:expr, $b0:expr }
        { $p1:pat, $f1:expr, $c1:expr, $b1:expr }
        { $p2:pat, $f2:expr, $c2:expr, $b2:expr }
        { $p3:pat, $f3:expr, $c3:expr, $b3:expr }
        { $p4:pat, $f4:expr, $c4:expr, $b4:expr }
        { $p5:pat, $f5:expr, $c5:expr, $b5:expr }
        { $p6:pat, $f6:expr, $c6:expr, $b6:expr }
        { $p7:pat, $f7:expr, $c7:expr, $b7:expr }
    ) => {{
        let mut _sf0 = $f0;
        let mut _sf1 = $f1;
        let mut _sf2 = $f2;
        let mut _sf3 = $f3;
        let mut _sf4 = $f4;
        let mut _sf5 = $f5;
        let mut _sf6 = $f6;
        let mut _sf7 = $f7;
        let mut _sf0 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf0) };
        let mut _sf1 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf1) };
        let mut _sf2 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf2) };
        let mut _sf3 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf3) };
        let mut _sf4 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf4) };
        let mut _sf5 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf5) };
        let mut _sf6 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf6) };
        let mut _sf7 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf7) };
        let mut _sd0 = false;
        let mut _sd1 = false;
        let mut _sd2 = false;
        let mut _sd3 = false;
        let mut _sd4 = false;
        let mut _sd5 = false;
        let mut _sd6 = false;
        let mut _sd7 = false;

        let _start: u32 = $start;
        ::core::future::poll_fn(|_cx| {
            let mut _pending = 0u32;
            for _i in 0..8u32 {
                match _start.wrapping_add(_i) % 8 {
                    0 => {
                        $crate::__select_arm!(_cx, _sd0, _pending, _sf0, $c0, $p0, $b0);
                    }
                    1 => {
                        $crate::__select_arm!(_cx, _sd1, _pending, _sf1, $c1, $p1, $b1);
                    }
                    2 => {
                        $crate::__select_arm!(_cx, _sd2, _pending, _sf2, $c2, $p2, $b2);
                    }
                    3 => {
                        $crate::__select_arm!(_cx, _sd3, _pending, _sf3, $c3, $p3, $b3);
                    }
                    4 => {
                        $crate::__select_arm!(_cx, _sd4, _pending, _sf4, $c4, $p4, $b4);
                    }
                    5 => {
                        $crate::__select_arm!(_cx, _sd5, _pending, _sf5, $c5, $p5, $b5);
                    }
                    6 => {
                        $crate::__select_arm!(_cx, _sd6, _pending, _sf6, $c6, $p6, $b6);
                    }
                    7 => {
                        $crate::__select_arm!(_cx, _sd7, _pending, _sf7, $c7, $p7, $b7);
                    }
                    _ => unsafe { ::core::hint::unreachable_unchecked() },
                }
            }
            if _pending == 0 {
                #[allow(unreachable_code)]
                return ::core::task::Poll::Ready($else_body);
            }
            ::core::task::Poll::Pending
        })
        .await
    }};

    // ════════════════════════════════════════════════════════════════════
    // 9 branches
    // ════════════════════════════════════════════════════════════════════
    ($start:expr; $else_body:tt;
        { $p0:pat, $f0:expr, $c0:expr, $b0:expr }
        { $p1:pat, $f1:expr, $c1:expr, $b1:expr }
        { $p2:pat, $f2:expr, $c2:expr, $b2:expr }
        { $p3:pat, $f3:expr, $c3:expr, $b3:expr }
        { $p4:pat, $f4:expr, $c4:expr, $b4:expr }
        { $p5:pat, $f5:expr, $c5:expr, $b5:expr }
        { $p6:pat, $f6:expr, $c6:expr, $b6:expr }
        { $p7:pat, $f7:expr, $c7:expr, $b7:expr }
        { $p8:pat, $f8:expr, $c8:expr, $b8:expr }
    ) => {{
        let mut _sf0 = $f0;
        let mut _sf1 = $f1;
        let mut _sf2 = $f2;
        let mut _sf3 = $f3;
        let mut _sf4 = $f4;
        let mut _sf5 = $f5;
        let mut _sf6 = $f6;
        let mut _sf7 = $f7;
        let mut _sf8 = $f8;
        let mut _sf0 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf0) };
        let mut _sf1 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf1) };
        let mut _sf2 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf2) };
        let mut _sf3 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf3) };
        let mut _sf4 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf4) };
        let mut _sf5 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf5) };
        let mut _sf6 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf6) };
        let mut _sf7 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf7) };
        let mut _sf8 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf8) };
        let mut _sd0 = false;
        let mut _sd1 = false;
        let mut _sd2 = false;
        let mut _sd3 = false;
        let mut _sd4 = false;
        let mut _sd5 = false;
        let mut _sd6 = false;
        let mut _sd7 = false;
        let mut _sd8 = false;

        let _start: u32 = $start;
        ::core::future::poll_fn(|_cx| {
            let mut _pending = 0u32;
            for _i in 0..9u32 {
                match _start.wrapping_add(_i) % 9 {
                    0 => {
                        $crate::__select_arm!(_cx, _sd0, _pending, _sf0, $c0, $p0, $b0);
                    }
                    1 => {
                        $crate::__select_arm!(_cx, _sd1, _pending, _sf1, $c1, $p1, $b1);
                    }
                    2 => {
                        $crate::__select_arm!(_cx, _sd2, _pending, _sf2, $c2, $p2, $b2);
                    }
                    3 => {
                        $crate::__select_arm!(_cx, _sd3, _pending, _sf3, $c3, $p3, $b3);
                    }
                    4 => {
                        $crate::__select_arm!(_cx, _sd4, _pending, _sf4, $c4, $p4, $b4);
                    }
                    5 => {
                        $crate::__select_arm!(_cx, _sd5, _pending, _sf5, $c5, $p5, $b5);
                    }
                    6 => {
                        $crate::__select_arm!(_cx, _sd6, _pending, _sf6, $c6, $p6, $b6);
                    }
                    7 => {
                        $crate::__select_arm!(_cx, _sd7, _pending, _sf7, $c7, $p7, $b7);
                    }
                    8 => {
                        $crate::__select_arm!(_cx, _sd8, _pending, _sf8, $c8, $p8, $b8);
                    }
                    _ => unsafe { ::core::hint::unreachable_unchecked() },
                }
            }
            if _pending == 0 {
                #[allow(unreachable_code)]
                return ::core::task::Poll::Ready($else_body);
            }
            ::core::task::Poll::Pending
        })
        .await
    }};

    // ════════════════════════════════════════════════════════════════════
    // 10 branches
    // ════════════════════════════════════════════════════════════════════
    ($start:expr; $else_body:tt;
        { $p0:pat, $f0:expr, $c0:expr, $b0:expr }
        { $p1:pat, $f1:expr, $c1:expr, $b1:expr }
        { $p2:pat, $f2:expr, $c2:expr, $b2:expr }
        { $p3:pat, $f3:expr, $c3:expr, $b3:expr }
        { $p4:pat, $f4:expr, $c4:expr, $b4:expr }
        { $p5:pat, $f5:expr, $c5:expr, $b5:expr }
        { $p6:pat, $f6:expr, $c6:expr, $b6:expr }
        { $p7:pat, $f7:expr, $c7:expr, $b7:expr }
        { $p8:pat, $f8:expr, $c8:expr, $b8:expr }
        { $p9:pat, $f9:expr, $c9:expr, $b9:expr }
    ) => {{
        let mut _sf0 = $f0;
        let mut _sf1 = $f1;
        let mut _sf2 = $f2;
        let mut _sf3 = $f3;
        let mut _sf4 = $f4;
        let mut _sf5 = $f5;
        let mut _sf6 = $f6;
        let mut _sf7 = $f7;
        let mut _sf8 = $f8;
        let mut _sf9 = $f9;
        let mut _sf0 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf0) };
        let mut _sf1 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf1) };
        let mut _sf2 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf2) };
        let mut _sf3 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf3) };
        let mut _sf4 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf4) };
        let mut _sf5 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf5) };
        let mut _sf6 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf6) };
        let mut _sf7 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf7) };
        let mut _sf8 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf8) };
        let mut _sf9 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf9) };
        let mut _sd0 = false;
        let mut _sd1 = false;
        let mut _sd2 = false;
        let mut _sd3 = false;
        let mut _sd4 = false;
        let mut _sd5 = false;
        let mut _sd6 = false;
        let mut _sd7 = false;
        let mut _sd8 = false;
        let mut _sd9 = false;

        let _start: u32 = $start;
        ::core::future::poll_fn(|_cx| {
            let mut _pending = 0u32;
            for _i in 0..10u32 {
                match _start.wrapping_add(_i) % 10 {
                    0 => {
                        $crate::__select_arm!(_cx, _sd0, _pending, _sf0, $c0, $p0, $b0);
                    }
                    1 => {
                        $crate::__select_arm!(_cx, _sd1, _pending, _sf1, $c1, $p1, $b1);
                    }
                    2 => {
                        $crate::__select_arm!(_cx, _sd2, _pending, _sf2, $c2, $p2, $b2);
                    }
                    3 => {
                        $crate::__select_arm!(_cx, _sd3, _pending, _sf3, $c3, $p3, $b3);
                    }
                    4 => {
                        $crate::__select_arm!(_cx, _sd4, _pending, _sf4, $c4, $p4, $b4);
                    }
                    5 => {
                        $crate::__select_arm!(_cx, _sd5, _pending, _sf5, $c5, $p5, $b5);
                    }
                    6 => {
                        $crate::__select_arm!(_cx, _sd6, _pending, _sf6, $c6, $p6, $b6);
                    }
                    7 => {
                        $crate::__select_arm!(_cx, _sd7, _pending, _sf7, $c7, $p7, $b7);
                    }
                    8 => {
                        $crate::__select_arm!(_cx, _sd8, _pending, _sf8, $c8, $p8, $b8);
                    }
                    9 => {
                        $crate::__select_arm!(_cx, _sd9, _pending, _sf9, $c9, $p9, $b9);
                    }
                    _ => unsafe { ::core::hint::unreachable_unchecked() },
                }
            }
            if _pending == 0 {
                #[allow(unreachable_code)]
                return ::core::task::Poll::Ready($else_body);
            }
            ::core::task::Poll::Pending
        })
        .await
    }};

    // ════════════════════════════════════════════════════════════════════
    // 11 branches
    // ════════════════════════════════════════════════════════════════════
    ($start:expr; $else_body:tt;
        { $p0:pat, $f0:expr, $c0:expr, $b0:expr }
        { $p1:pat, $f1:expr, $c1:expr, $b1:expr }
        { $p2:pat, $f2:expr, $c2:expr, $b2:expr }
        { $p3:pat, $f3:expr, $c3:expr, $b3:expr }
        { $p4:pat, $f4:expr, $c4:expr, $b4:expr }
        { $p5:pat, $f5:expr, $c5:expr, $b5:expr }
        { $p6:pat, $f6:expr, $c6:expr, $b6:expr }
        { $p7:pat, $f7:expr, $c7:expr, $b7:expr }
        { $p8:pat, $f8:expr, $c8:expr, $b8:expr }
        { $p9:pat, $f9:expr, $c9:expr, $b9:expr }
        { $p10:pat, $f10:expr, $c10:expr, $b10:expr }
    ) => {{
        let mut _sf0 = $f0;
        let mut _sf1 = $f1;
        let mut _sf2 = $f2;
        let mut _sf3 = $f3;
        let mut _sf4 = $f4;
        let mut _sf5 = $f5;
        let mut _sf6 = $f6;
        let mut _sf7 = $f7;
        let mut _sf8 = $f8;
        let mut _sf9 = $f9;
        let mut _sf10 = $f10;
        let mut _sf0 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf0) };
        let mut _sf1 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf1) };
        let mut _sf2 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf2) };
        let mut _sf3 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf3) };
        let mut _sf4 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf4) };
        let mut _sf5 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf5) };
        let mut _sf6 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf6) };
        let mut _sf7 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf7) };
        let mut _sf8 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf8) };
        let mut _sf9 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf9) };
        let mut _sf10 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf10) };
        let mut _sd0 = false;
        let mut _sd1 = false;
        let mut _sd2 = false;
        let mut _sd3 = false;
        let mut _sd4 = false;
        let mut _sd5 = false;
        let mut _sd6 = false;
        let mut _sd7 = false;
        let mut _sd8 = false;
        let mut _sd9 = false;
        let mut _sd10 = false;

        let _start: u32 = $start;
        ::core::future::poll_fn(|_cx| {
            let mut _pending = 0u32;
            for _i in 0..11u32 {
                match _start.wrapping_add(_i) % 11 {
                    0 => {
                        $crate::__select_arm!(_cx, _sd0, _pending, _sf0, $c0, $p0, $b0);
                    }
                    1 => {
                        $crate::__select_arm!(_cx, _sd1, _pending, _sf1, $c1, $p1, $b1);
                    }
                    2 => {
                        $crate::__select_arm!(_cx, _sd2, _pending, _sf2, $c2, $p2, $b2);
                    }
                    3 => {
                        $crate::__select_arm!(_cx, _sd3, _pending, _sf3, $c3, $p3, $b3);
                    }
                    4 => {
                        $crate::__select_arm!(_cx, _sd4, _pending, _sf4, $c4, $p4, $b4);
                    }
                    5 => {
                        $crate::__select_arm!(_cx, _sd5, _pending, _sf5, $c5, $p5, $b5);
                    }
                    6 => {
                        $crate::__select_arm!(_cx, _sd6, _pending, _sf6, $c6, $p6, $b6);
                    }
                    7 => {
                        $crate::__select_arm!(_cx, _sd7, _pending, _sf7, $c7, $p7, $b7);
                    }
                    8 => {
                        $crate::__select_arm!(_cx, _sd8, _pending, _sf8, $c8, $p8, $b8);
                    }
                    9 => {
                        $crate::__select_arm!(_cx, _sd9, _pending, _sf9, $c9, $p9, $b9);
                    }
                    10 => {
                        $crate::__select_arm!(_cx, _sd10, _pending, _sf10, $c10, $p10, $b10);
                    }
                    _ => unsafe { ::core::hint::unreachable_unchecked() },
                }
            }
            if _pending == 0 {
                #[allow(unreachable_code)]
                return ::core::task::Poll::Ready($else_body);
            }
            ::core::task::Poll::Pending
        })
        .await
    }};

    // ════════════════════════════════════════════════════════════════════
    // 12 branches
    // ════════════════════════════════════════════════════════════════════
    ($start:expr; $else_body:tt;
        { $p0:pat, $f0:expr, $c0:expr, $b0:expr }
        { $p1:pat, $f1:expr, $c1:expr, $b1:expr }
        { $p2:pat, $f2:expr, $c2:expr, $b2:expr }
        { $p3:pat, $f3:expr, $c3:expr, $b3:expr }
        { $p4:pat, $f4:expr, $c4:expr, $b4:expr }
        { $p5:pat, $f5:expr, $c5:expr, $b5:expr }
        { $p6:pat, $f6:expr, $c6:expr, $b6:expr }
        { $p7:pat, $f7:expr, $c7:expr, $b7:expr }
        { $p8:pat, $f8:expr, $c8:expr, $b8:expr }
        { $p9:pat, $f9:expr, $c9:expr, $b9:expr }
        { $p10:pat, $f10:expr, $c10:expr, $b10:expr }
        { $p11:pat, $f11:expr, $c11:expr, $b11:expr }
    ) => {{
        let mut _sf0 = $f0;
        let mut _sf1 = $f1;
        let mut _sf2 = $f2;
        let mut _sf3 = $f3;
        let mut _sf4 = $f4;
        let mut _sf5 = $f5;
        let mut _sf6 = $f6;
        let mut _sf7 = $f7;
        let mut _sf8 = $f8;
        let mut _sf9 = $f9;
        let mut _sf10 = $f10;
        let mut _sf11 = $f11;
        let mut _sf0 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf0) };
        let mut _sf1 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf1) };
        let mut _sf2 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf2) };
        let mut _sf3 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf3) };
        let mut _sf4 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf4) };
        let mut _sf5 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf5) };
        let mut _sf6 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf6) };
        let mut _sf7 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf7) };
        let mut _sf8 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf8) };
        let mut _sf9 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf9) };
        let mut _sf10 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf10) };
        let mut _sf11 = unsafe { ::core::pin::Pin::new_unchecked(&mut _sf11) };
        let mut _sd0 = false;
        let mut _sd1 = false;
        let mut _sd2 = false;
        let mut _sd3 = false;
        let mut _sd4 = false;
        let mut _sd5 = false;
        let mut _sd6 = false;
        let mut _sd7 = false;
        let mut _sd8 = false;
        let mut _sd9 = false;
        let mut _sd10 = false;
        let mut _sd11 = false;

        let _start: u32 = $start;
        ::core::future::poll_fn(|_cx| {
            let mut _pending = 0u32;
            for _i in 0..12u32 {
                match _start.wrapping_add(_i) % 12 {
                    0 => {
                        $crate::__select_arm!(_cx, _sd0, _pending, _sf0, $c0, $p0, $b0);
                    }
                    1 => {
                        $crate::__select_arm!(_cx, _sd1, _pending, _sf1, $c1, $p1, $b1);
                    }
                    2 => {
                        $crate::__select_arm!(_cx, _sd2, _pending, _sf2, $c2, $p2, $b2);
                    }
                    3 => {
                        $crate::__select_arm!(_cx, _sd3, _pending, _sf3, $c3, $p3, $b3);
                    }
                    4 => {
                        $crate::__select_arm!(_cx, _sd4, _pending, _sf4, $c4, $p4, $b4);
                    }
                    5 => {
                        $crate::__select_arm!(_cx, _sd5, _pending, _sf5, $c5, $p5, $b5);
                    }
                    6 => {
                        $crate::__select_arm!(_cx, _sd6, _pending, _sf6, $c6, $p6, $b6);
                    }
                    7 => {
                        $crate::__select_arm!(_cx, _sd7, _pending, _sf7, $c7, $p7, $b7);
                    }
                    8 => {
                        $crate::__select_arm!(_cx, _sd8, _pending, _sf8, $c8, $p8, $b8);
                    }
                    9 => {
                        $crate::__select_arm!(_cx, _sd9, _pending, _sf9, $c9, $p9, $b9);
                    }
                    10 => {
                        $crate::__select_arm!(_cx, _sd10, _pending, _sf10, $c10, $p10, $b10);
                    }
                    11 => {
                        $crate::__select_arm!(_cx, _sd11, _pending, _sf11, $c11, $p11, $b11);
                    }
                    _ => unsafe { ::core::hint::unreachable_unchecked() },
                }
            }
            if _pending == 0 {
                #[allow(unreachable_code)]
                return ::core::task::Poll::Ready($else_body);
            }
            ::core::task::Poll::Pending
        })
        .await
    }};
}
