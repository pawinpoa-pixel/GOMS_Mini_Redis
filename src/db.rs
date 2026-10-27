//! The data store that every client shares.
//!
//! All data sits behind one lock (`Mutex`). Each command takes the lock,
//! does all of its work, and releases it. So no two commands ever overlap:
//! each one happens at a single instant (while it holds the lock), which is
//! what makes the service linearizable.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// How many databases the server has (numbered 0 to 15).
pub const DATABASE_COUNT: usize = 16;

/// All 16 databases. Like `Db`, cloning it is cheap and every clone
/// points at the same databases.
///
/// Each database has its own lock. That's still linearizable: every command
/// touches only one database, and databases never share data.
#[derive(Clone)]
pub struct Databases {
     all: Arc<Vec<Db>>,
}

impl Databases {
     pub fn new() -> Self {
          let all = (0..DATABASE_COUNT).map(|_| Db::new()).collect();
          Self { all: Arc::new(all) }
     }

     /// Database number `index`, or `None` if there is no such database.
     pub fn get(&self, index: usize) -> Option<&Db> {
          self.all.get(index)
     }
}

impl Default for Databases {
     fn default() -> Self {
          Self::new()
     }
}

/// One database: a handle to a shared store. Cloning it is cheap: every clone points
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

     /// Counts how many of `keys` exist. A key listed twice counts twice.
     /// All keys are checked under one lock, so the count is from one instant.
     pub fn count_existing(&self, keys: &[Vec<u8>]) -> usize {
          let entries = self.entries.lock().unwrap();
          keys.iter().filter(|key| entries.contains_key(*key)).count()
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


     #[test]
     fn counts_existing_keys_including_repeats() {
          let db = Db::new();
          db.set(b"a".to_vec(), b"1".to_vec());
          db.set(b"b".to_vec(), b"2".to_vec());

          let keys = [
               b"a".to_vec(),
               b"missing".to_vec(),
               b"b".to_vec(),
               b"a".to_vec(),
          ];
          assert_eq!(db.count_existing(&keys), 3);
     }

     #[test]
     fn there_are_16_separate_databases() {
          let databases = Databases::new();
          databases
               .get(0)
               .unwrap()
               .set(b"name".to_vec(), b"Ada".to_vec());

          assert_eq!(databases.get(1).unwrap().get(b"name"), None);
          assert!(databases.get(15).is_some());
          assert!(databases.get(16).is_none());
     }
}
