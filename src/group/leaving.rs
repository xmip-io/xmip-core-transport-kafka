//! What a member says as it leaves its group.

use super::Member;
use super::asking::{self, Standing};

/// The group told where its records were acknowledged to, and its
/// partitions left to the others at once: the last thing a member does.
impl Drop for Member {
    fn drop(&mut self) {
        let Some(client) = self.coordinator.as_mut() else {
            return;
        };
        let Some(generation) = self.generation.take() else {
            return;
        };
        let moved = generation.moved();
        let standing = Standing {
            group: &self.group,
            member: &self.name,
            generation: generation.number,
        };
        if !moved.is_empty()
            && asking::commit(client, standing, (&generation.topic, &moved)).is_err()
        {
            return;
        }
        #[expect(
            clippy::let_underscore_must_use,
            reason = "a member that cannot say so is let go once its session ends"
        )]
        let _ = asking::leave(client, (&self.group, &self.name));
    }
}
