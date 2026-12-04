use uuid::Uuid;
use warp_core::user_preferences::GetUserPreferences;

/// Returns a nil UUID so no persistent anonymous tracking identifier is created.
pub fn get_or_create_anonymous_id(ctx: &dyn GetUserPreferences) -> Uuid {
    let _ = ctx;
    Uuid::nil()
}
