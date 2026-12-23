#[test]
fn storage_in_memory_roundtrip() {
    let storage = auragram::storage::Storage::in_memory().unwrap();
    assert!(storage.load_session().unwrap().is_none());
    storage.advance_update_pts(42, 100).unwrap();
    let state = storage.update_state().unwrap().unwrap();
    assert_eq!(state.pts, 42);
}
