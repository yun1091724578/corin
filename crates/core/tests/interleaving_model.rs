use corin_core::FiberState;

fn explore_all_interleavings<S, F, C>(
    initial: S,
    actor_count: usize,
    step: &F,
    check_final: &C,
) -> usize
where
    S: Clone,
    F: Fn(&mut S, usize) -> StepResult,
    C: Fn(&S),
{
    fn dfs<S, F, C>(
        state: S,
        actor_count: usize,
        step: &F,
        check_final: &C,
        completed_schedules: &mut usize,
    ) where
        S: Clone,
        F: Fn(&mut S, usize) -> StepResult,
        C: Fn(&S),
    {
        let mut any_runnable = false;
        let mut all_done = true;

        for actor in 0..actor_count {
            let mut next = state.clone();
            match step(&mut next, actor) {
                StepResult::Stepped => {
                    any_runnable = true;
                    all_done = false;
                    dfs(next, actor_count, step, check_final, completed_schedules);
                }
                StepResult::Blocked => {
                    all_done = false;
                }
                StepResult::Done => {}
            }
        }

        if all_done {
            check_final(&state);
            *completed_schedules += 1;
        } else if !any_runnable {
            panic!("deadlock detected: some actors are blocked and none are runnable");
        }
    }

    let mut total = 0;
    dfs(initial, actor_count, step, check_final, &mut total);
    assert!(total > 0, "model must explore at least one schedule");
    total
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StepResult {
    Stepped,
    Blocked,
    Done,
}

#[derive(Clone)]
struct CancelModel {
    cancelled: bool,
    waiter_registered: [bool; 2],
    waiter_woken: [bool; 2],
    pc: [u8; 3],
}

#[test]
fn dfs_cancel_token_multi_waiter_no_lost_wakeup() {
    let init = CancelModel {
        cancelled: false,
        waiter_registered: [false; 2],
        waiter_woken: [false; 2],
        pc: [0; 3],
    };
    let schedules = explore_all_interleavings(
        init,
        3,
        &|s, actor| {
            if actor == 0 {
                match s.pc[0] {
                    0 => {
                        s.cancelled = true;
                        s.pc[0] = 1;
                        StepResult::Stepped
                    }
                    1 => {
                        for i in 0..2 {
                            if s.waiter_registered[i] {
                                s.waiter_woken[i] = true;
                            }
                        }
                        s.pc[0] = 2;
                        StepResult::Stepped
                    }
                    _ => StepResult::Done,
                }
            } else {
                let w = actor - 1;
                match s.pc[actor] {
                    0 => {
                        s.waiter_registered[w] = true;
                        s.pc[actor] = 1;
                        StepResult::Stepped
                    }
                    1 => {
                        if s.cancelled {
                            s.pc[actor] = 3;
                        } else {
                            s.pc[actor] = 2;
                        }
                        StepResult::Stepped
                    }
                    2 => {
                        if s.waiter_woken[w] {
                            s.pc[actor] = 3;
                            StepResult::Stepped
                        } else {
                            StepResult::Blocked
                        }
                    }
                    _ => StepResult::Done,
                }
            }
        },
        &|s| {
            assert!(s.cancelled);
            assert_eq!(s.pc, [2, 3, 3]);
        },
    );
    assert!(
        schedules >= 10,
        "expected thorough schedule exploration, got {schedules}"
    );
}

#[derive(Clone)]
struct FiberLoadDisposeModel {
    disposed: bool,
    state: FiberState,
    saw_disposed_state: bool,
    illegal_resurrection: bool,
    effect_gate_closed: bool,
    effects_registered: usize,
    effects_disposed: usize,
    driver_held_by: Option<usize>,
    pc: [u8; 2],
}

impl FiberLoadDisposeModel {
    fn set_state(&mut self, next: FiberState) {
        if self.state == next {
            return;
        }
        if self.disposed && !matches!(next, FiberState::Disposed | FiberState::Unloading) {
            return;
        }
        self.state = next;
        if next == FiberState::Disposed {
            self.saw_disposed_state = true;
        } else if self.saw_disposed_state
            && !matches!(next, FiberState::Disposed | FiberState::Unloading)
        {
            self.illegal_resurrection = true;
        }
    }
}

#[test]
fn dfs_fiber_settle_load_vs_dispose_absorbing_invariant() {
    let init = FiberLoadDisposeModel {
        disposed: false,
        state: FiberState::Pending,
        saw_disposed_state: false,
        illegal_resurrection: false,
        effect_gate_closed: false,
        effects_registered: 0,
        effects_disposed: 0,
        driver_held_by: None,
        pc: [0; 2],
    };
    let schedules = explore_all_interleavings(
        init,
        2,
        &|s, actor| {
            if actor == 0 {
                match s.pc[0] {
                    0 => {
                        if s.driver_held_by.is_some() {
                            return StepResult::Blocked;
                        }
                        s.driver_held_by = Some(0);
                        s.pc[0] = 1;
                        StepResult::Stepped
                    }
                    1 => {
                        if s.disposed {
                            s.pc[0] = 5;
                        } else {
                            s.effect_gate_closed = false;
                            s.set_state(FiberState::Loading);
                            s.pc[0] = 2;
                        }
                        StepResult::Stepped
                    }
                    2 => {
                        if !s.effect_gate_closed {
                            s.effects_registered += 1;
                        }
                        s.pc[0] = 3;
                        StepResult::Stepped
                    }
                    3 => {
                        if s.disposed {
                            s.pc[0] = 5;
                        } else {
                            s.set_state(FiberState::Active);
                            s.pc[0] = 4;
                        }
                        StepResult::Stepped
                    }
                    4 => {
                        if s.disposed {
                            s.pc[0] = 5;
                        } else {
                            s.driver_held_by = None;
                            s.pc[0] = 7;
                        }
                        StepResult::Stepped
                    }
                    5 => {
                        s.set_state(FiberState::Unloading);
                        s.effect_gate_closed = true;
                        s.effects_disposed += s.effects_registered;
                        s.effects_registered = 0;
                        s.pc[0] = 6;
                        StepResult::Stepped
                    }
                    6 => {
                        s.set_state(FiberState::Disposed);
                        s.driver_held_by = None;
                        s.pc[0] = 7;
                        StepResult::Stepped
                    }
                    _ => StepResult::Done,
                }
            } else {
                match s.pc[1] {
                    0 => {
                        s.disposed = true;
                        s.pc[1] = 1;
                        StepResult::Stepped
                    }
                    1 => {
                        s.effect_gate_closed = true;
                        s.set_state(FiberState::Disposed);
                        s.pc[1] = 2;
                        StepResult::Stepped
                    }
                    2 => {
                        if s.driver_held_by.is_some() {
                            return StepResult::Blocked;
                        }
                        s.driver_held_by = Some(1);
                        s.pc[1] = 3;
                        StepResult::Stepped
                    }
                    3 => {
                        s.set_state(FiberState::Unloading);
                        s.effect_gate_closed = true;
                        s.effects_disposed += s.effects_registered;
                        s.effects_registered = 0;
                        s.set_state(FiberState::Disposed);
                        s.driver_held_by = None;
                        s.pc[1] = 4;
                        StepResult::Stepped
                    }
                    _ => StepResult::Done,
                }
            }
        },
        &|s| {
            assert!(s.disposed);
            assert_eq!(s.state, FiberState::Disposed);
            assert!(
                !s.illegal_resurrection,
                "illegal resurrection from Disposed"
            );
            assert!(s.effect_gate_closed);
            assert_eq!(s.effects_registered, 0, "leaked effect after dispose");
            assert!(s.driver_held_by.is_none());
        },
    );
    assert!(
        schedules >= 10,
        "expected thorough schedule exploration, got {schedules}"
    );
}

#[derive(Clone)]
struct StoreUnregModel {
    runtimes_lock: Option<usize>,
    fibers_lock: Option<usize>,
    runtime_in_table: bool,
    runtime_fibers: [bool; 2],
    pc: [u8; 2],
}

#[test]
fn dfs_store_unregister_vs_register_fiber_no_orphan() {
    let init = StoreUnregModel {
        runtimes_lock: None,
        fibers_lock: None,
        runtime_in_table: true,
        runtime_fibers: [true, false],
        pc: [0; 2],
    };
    let schedules = explore_all_interleavings(
        init,
        2,
        &|s, actor| {
            if actor == 0 {
                match s.pc[0] {
                    0 => {
                        if s.runtimes_lock.is_some() {
                            return StepResult::Blocked;
                        }
                        s.runtimes_lock = Some(0);
                        s.pc[0] = 1;
                        StepResult::Stepped
                    }
                    1 => {
                        if s.fibers_lock.is_some() {
                            return StepResult::Blocked;
                        }
                        s.fibers_lock = Some(0);
                        s.runtime_fibers[0] = false;
                        let empty = !s.runtime_fibers[0] && !s.runtime_fibers[1];
                        s.fibers_lock = None;
                        if empty {
                            s.runtime_in_table = false;
                        }
                        s.runtimes_lock = None;
                        s.pc[0] = 2;
                        StepResult::Stepped
                    }
                    _ => StepResult::Done,
                }
            } else {
                match s.pc[1] {
                    0 => {
                        if s.runtimes_lock.is_some() {
                            return StepResult::Blocked;
                        }
                        s.runtimes_lock = Some(1);
                        s.runtime_in_table = true;
                        s.runtimes_lock = None;
                        s.pc[1] = 1;
                        StepResult::Stepped
                    }
                    1 => {
                        if s.runtimes_lock.is_some() {
                            return StepResult::Blocked;
                        }
                        s.runtimes_lock = Some(1);
                        s.runtime_in_table = true;
                        s.pc[1] = 2;
                        StepResult::Stepped
                    }
                    2 => {
                        if s.fibers_lock.is_some() {
                            return StepResult::Blocked;
                        }
                        s.fibers_lock = Some(1);
                        s.runtime_fibers[1] = true;
                        s.fibers_lock = None;
                        s.runtimes_lock = None;
                        s.pc[1] = 3;
                        StepResult::Stepped
                    }
                    _ => StepResult::Done,
                }
            }
        },
        &|s| {
            assert!(s.runtime_in_table, "runtime evicted while fiber 1 is live!");
            assert!(!s.runtime_fibers[0]);
            assert!(s.runtime_fibers[1], "fiber 1 was orphaned!");
        },
    );
    assert_eq!(schedules, 3);
}
