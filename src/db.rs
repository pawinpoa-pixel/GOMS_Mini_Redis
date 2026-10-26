//! The data store that every client shares.
//!
//! All data sits behind one lock (`Mutex`). Each command takes the lock,
//! does all of its work, and releases it. So no two commands ever overlap:
//! each one happens at a single instant (while it holds the lock), which is
//! what makes the service linearizable.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// A handle to the shared store. Cloning it is cheap: every clone points
/// at the same data (that's what the `Arc` is for).
#[derive(Clone, Default)]
pub struct Db {
     entries: Arc<Mutex<HashMap<Vec<u8>, Vec<u8>>>>,
}

impl Db {
     pub fn new() -> Self {
          Self::default()
     }

     pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
          let entries = self.entries.lock().unwrap();
          entries.get(key).cloned()
     }

     pub fn set(&self, key: Vec<u8>, value: Vec<u8>) {
          let mut entries = self.entries.lock().unwrap();
          entries.insert(key, value);
     }
}

#[cfg(test)]
mod tests {
     use super::*;

     #[test]
     fn missing_key_has_no_value() {
          assert_eq!(Db::new().get(b"nothing"), None);
     }

     #[test]
     fn get_returns_what_set_stored() {
          let db = Db::new();
          db.set(b"name".to_vec(), b"Ada".to_vec());
          assert_eq!(db.get(b"name"), Some(b"Ada".to_vec()));
     }

     #[test]
     fn set_overwrites_the_old_value() {
          let db = Db::new();
          db.set(b"name".to_vec(), b"Ada".to_vec());
          db.set(b"name".to_vec(), b"Grace".to_vec());
          assert_eq!(db.get(b"name"), Some(b"Grace".to_vec()));
     }

     #[test]
     fn clones_share_the_same_data() {
          // Each client task gets its own clone, and they must all see one store.
          let db = Db::new();
          let other_client = db.clone();
          other_client.set(b"name".to_vec(), b"Ada".to_vec());
          assert_eq!(db.get(b"name"), Some(b"Ada".to_vec()));
     }
}
