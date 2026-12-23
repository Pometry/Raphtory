#[doc(hidden)]
pub use tracing::error;

/// Panics under `panic-on-drop` and in tests, unless the thread is already panicking.
#[cfg(any(test, feature = "panic-on-drop"))]
#[macro_export]
macro_rules! drop_error {
    ($($arg:tt)*) => {{
        if ::std::thread::panicking() {
            $crate::error!($($arg)*)
        } else {
            panic!($($arg)*)
        }
    }};
}

#[cfg(not(any(test, feature = "panic-on-drop")))]
#[macro_export]
macro_rules! drop_error {
    ($($arg:tt)*) => {{
        $crate::error!($($arg)*)
    }};
}

#[test]
#[should_panic]
fn test_drop_error() {
    drop_error!("failed");
}

#[test]
#[should_panic(expected = "first")]
fn test_drop_error_while_panicking_logs() {
    struct Dropped;
    impl Drop for Dropped {
        fn drop(&mut self) {
            drop_error!("second");
        }
    }
    let _dropped = Dropped;
    panic!("first");
}
