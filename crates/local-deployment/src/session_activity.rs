use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use uuid::Uuid;

/// Tracks, per session, the processes whose exit monitor has not settled yet.
///
/// A process stops being `running` in the database well before its monitor
/// is done: committing, starting the next action and handling the queued
/// message all happen afterwards. A session with an unsettled monitor is
/// therefore not idle, even when no process in it is running.
///
/// Read and changed under the session start lock, except for the guard being
/// dropped when a monitor panics.
#[derive(Clone, Default)]
pub(crate) struct SessionActivity {
    /// Session id -> unsettled execution ids -> whether Stop was requested.
    sessions: Arc<Mutex<HashMap<Uuid, HashMap<Uuid, bool>>>>,
}

impl SessionActivity {
    /// Track `exec_id` in `session_id` until the guard is dropped.
    pub(crate) fn enter(&self, session_id: Uuid, exec_id: Uuid) -> ActivityGuard {
        self.sessions
            .lock()
            .unwrap()
            .entry(session_id)
            .or_default()
            .insert(exec_id, false);
        ActivityGuard {
            activity: self.clone(),
            session_id,
            exec_id,
        }
    }

    pub(crate) fn is_idle(&self, session_id: Uuid) -> bool {
        !self.sessions.lock().unwrap().contains_key(&session_id)
    }

    /// Whether a process flagged by [`mark_stopped`](Self::mark_stopped) has
    /// yet to settle.
    pub(crate) fn is_stopping(&self, session_id: Uuid) -> bool {
        self.sessions
            .lock()
            .unwrap()
            .get(&session_id)
            .is_some_and(|execs| execs.values().any(|stopped| *stopped))
    }

    /// Flag every unsettled process of the session as stopped, so its monitor
    /// starts nothing more.
    pub(crate) fn mark_stopped(&self, session_id: Uuid) {
        if let Some(execs) = self.sessions.lock().unwrap().get_mut(&session_id) {
            execs.values_mut().for_each(|stopped| *stopped = true);
        }
    }
}

pub(crate) struct ActivityGuard {
    activity: SessionActivity,
    session_id: Uuid,
    exec_id: Uuid,
}

impl ActivityGuard {
    pub(crate) fn session_id(&self) -> Uuid {
        self.session_id
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.activity
            .sessions
            .lock()
            .unwrap()
            .get(&self.session_id)
            .and_then(|execs| execs.get(&self.exec_id))
            .copied()
            .unwrap_or(false)
    }
}

impl Drop for ActivityGuard {
    fn drop(&mut self) {
        let mut sessions = self.activity.sessions.lock().unwrap();
        if let Some(execs) = sessions.get_mut(&self.session_id) {
            execs.remove(&self.exec_id);
            if execs.is_empty() {
                sessions.remove(&self.session_id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_only_after_every_guard_is_dropped() {
        let activity = SessionActivity::default();
        let session_id = Uuid::new_v4();
        assert!(activity.is_idle(session_id));

        let first = activity.enter(session_id, Uuid::new_v4());
        let second = activity.enter(session_id, Uuid::new_v4());
        assert!(!activity.is_idle(session_id));

        drop(first);
        assert!(!activity.is_idle(session_id));
        drop(second);
        assert!(activity.is_idle(session_id));
    }

    #[test]
    fn sessions_are_tracked_separately() {
        let activity = SessionActivity::default();
        let _guard = activity.enter(Uuid::new_v4(), Uuid::new_v4());
        assert!(activity.is_idle(Uuid::new_v4()));
    }

    #[test]
    fn stop_flags_only_processes_already_tracked() {
        let activity = SessionActivity::default();
        let session_id = Uuid::new_v4();
        let before = activity.enter(session_id, Uuid::new_v4());
        let other_session = activity.enter(Uuid::new_v4(), Uuid::new_v4());

        activity.mark_stopped(session_id);
        let after = activity.enter(session_id, Uuid::new_v4());

        assert!(before.is_stopped());
        assert!(!after.is_stopped());
        assert!(!other_session.is_stopped());
        assert!(activity.is_stopping(session_id));

        drop(before);
        assert!(!activity.is_stopping(session_id));
    }
}
