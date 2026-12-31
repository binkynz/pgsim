#[cfg(any(kani, test))]
mod choice;
#[cfg(any(kani, test))]
mod clock;
#[cfg(any(kani, test))]
mod dpor;
#[cfg(any(kani, test))]
mod fault_set;
#[cfg(kani)]
mod lock_graph;
#[cfg(kani)]
mod shrink;
#[cfg(any(kani, test))]
mod shrink_policy;
#[cfg(any(kani, test))]
mod sweep;
