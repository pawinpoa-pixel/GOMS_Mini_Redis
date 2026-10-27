//! The data store that every client shares.
//!
//! Each database's data sits behind one lock (`Mutex`). Each command takes the lock,
//! does all of its work, and releases it. So no two commands ever overlap:
//! each one happens at a single instant (while it holds the lock), which is
//! what makes the service linearizable.

use std::collections::{HashMap, VecDeque};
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

/// What a key holds. Our commands use two kinds of value.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
     /// Made by SET, read by GET.
     String(Vec<u8>),
     /// Made by RPUSH / LPUSH. A `VecDeque` is fast to add to or remove from at both ends.
     List(VecDeque<Vec<u8>>),
}

/// Which end of a list: `Left` is the front (head), `Right` is the back (tail).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Side {
     Left,
     Right,
}

/// The key holds the wrong kind of value for this command (e.g. GET on a list).
#[derive(Debug, PartialEq)]
pub struct WrongType;

/// One database: a handle to a shared store. Cloning it is cheap: every clone points
/// at the same data (that's what the `Arc` is for).
#[derive(Clone, Default)]
pub struct Db {
     entries: Arc<Mutex<HashMap<Vec<u8>, Value>>>,
}

impl Db {
     pub fn new() -> Self {
          Self::default()
     }

     /// The string stored at `key`. Fails if `key` holds a list.
     pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, WrongType> {
          let entries = self.entries.lock().unwrap();
          match entries.get(key) {
               None => Ok(None),
               Some(Value::String(value)) => Ok(Some(value.clone())),
               Some(Value::List(_)) => Err(WrongType),
          }
     }

     /// Stores a string at `key`, replacing whatever was there (even a list).
     pub fn set(&self, key: Vec<u8>, value: Vec<u8>) {
          let mut entries = self.entries.lock().unwrap();
          entries.insert(key, Value::String(value));
     }

     /// Adds `values` one by one to the `side` end of the list at `key`,
     /// creating the list if needed. Returns the list's new length.
     /// Fails if `key` holds a string.
     ///
     /// Pushing one by one to the left reverses the order, like real Redis:
     /// LPUSH list a b c gives the list [c, b, a].
     pub fn push(&self, key: Vec<u8>, values: Vec<Vec<u8>>, side: Side) -> Result<usize, WrongType> {
          let mut entries = self.entries.lock().unwrap();
          let value = entries
               .entry(key)
               .or_insert_with(|| Value::List(VecDeque::new()));
          let Value::List(list) = value else {
               return Err(WrongType);
          };

          for item in values {
               match side {
                    Side::Left => list.push_front(item),
                    Side::Right => list.push_back(item),
               }
          }
          Ok(list.len())
     }

     /// Removes one item from the `side` end of the list at `key` and returns it.
     /// Returns `None` if there is no list. Fails if `key` holds a string.
     ///
     /// Redis never keeps empty lists, so taking the last item deletes the key.
     pub fn pop(&self, key: &[u8], side: Side) -> Result<Option<Vec<u8>>, WrongType> {
          let mut entries = self.entries.lock().unwrap();
          let list = match entries.get_mut(key) {
               None => return Ok(None),
               Some(Value::String(_)) => return Err(WrongType),
               Some(Value::List(list)) => list,
          };

          let item = match side {
               Side::Left => list.pop_front(),
               Side::Right => list.pop_back(),
          };
          if list.is_empty() {
               entries.remove(key);
          }
          Ok(item)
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
          assert_eq!(Db::new().get(b"nothing"), Ok(None));
     }

     #[test]
     fn get_returns_what_set_stored() {
          let db = Db::new();
          db.set(b"name".to_vec(), b"Ada".to_vec());
          assert_eq!(db.get(b"name"), Ok(Some(b"Ada".to_vec())));
     }

     #[test]
     fn set_overwrites_the_old_value() {
          let db = Db::new();
          db.set(b"name".to_vec(), b"Ada".to_vec());
          db.set(b"name".to_vec(), b"Grace".to_vec());
          assert_eq!(db.get(b"name"), Ok(Some(b"Grace".to_vec())));
     }

     fn words(items: &[&str]) -> Vec<Vec<u8>> {
          items.iter().map(|item| item.as_bytes().to_vec()).collect()
     }

     /// Puts a list straight into the store.
     fn insert_list(db: &Db, key: &str, items: &[&str]) {
          let list = words(items).into_iter().collect();
          let mut entries = db.entries.lock().unwrap();
          entries.insert(key.as_bytes().to_vec(), Value::List(list));
     }

     /// Reads the list at `key` straight from the store, front to back.
     fn list_at(db: &Db, key: &str) -> Vec<Vec<u8>> {
          let entries = db.entries.lock().unwrap();
          match entries.get(key.as_bytes()) {
               Some(Value::List(list)) => list.iter().cloned().collect(),
               other => panic!("expected a list, found {other:?}"),
          }
     }

     #[test]
     fn rpush_adds_to_the_back_and_returns_the_length() {
          let db = Db::new();
          assert_eq!(
               db.push(b"q".to_vec(), words(&["a", "b"]), Side::Right),
               Ok(2)
          );
          assert_eq!(db.push(b"q".to_vec(), words(&["c"]), Side::Right), Ok(3));
          assert_eq!(list_at(&db, "q"), words(&["a", "b", "c"]));
     }

     #[test]
     fn lpush_adds_to_the_front_one_by_one() {
          let db = Db::new();
          insert_list(&db, "q", &["x"]);
          assert_eq!(
               db.push(b"q".to_vec(), words(&["a", "b", "c"]), Side::Left),
               Ok(4)
          );
          assert_eq!(list_at(&db, "q"), words(&["c", "b", "a", "x"]));
     }

     #[test]
     fn push_onto_a_string_is_wrong_type_and_changes_nothing() {
          let db = Db::new();
          db.set(b"name".to_vec(), b"Ada".to_vec());
          assert_eq!(
               db.push(b"name".to_vec(), words(&["a"]), Side::Right),
               Err(WrongType)
          );
          assert_eq!(db.get(b"name"), Ok(Some(b"Ada".to_vec())));
     }

     #[test]
     fn pop_takes_from_the_chosen_end() {
          let db = Db::new();
          insert_list(&db, "q", &["a", "b", "c"]);
          assert_eq!(db.pop(b"q", Side::Left), Ok(Some(b"a".to_vec())));
          assert_eq!(db.pop(b"q", Side::Right), Ok(Some(b"c".to_vec())));
          assert_eq!(list_at(&db, "q"), words(&["b"]));
     }

     #[test]
     fn popping_the_last_item_deletes_the_key() {
          let db = Db::new();
          insert_list(&db, "q", &["a"]);
          assert_eq!(db.pop(b"q", Side::Left), Ok(Some(b"a".to_vec())));
          assert_eq!(db.count_existing(&[b"q".to_vec()]), 0);
     }

     #[test]
     fn pop_on_a_missing_key_or_a_string() {
          let db = Db::new();
          assert_eq!(db.pop(b"q", Side::Left), Ok(None));

          db.set(b"name".to_vec(), b"Ada".to_vec());
          assert_eq!(db.pop(b"name", Side::Left), Err(WrongType));
     }

     #[test]
     fn get_on_a_list_is_wrong_type() {
          let db = Db::new();
          insert_list(&db, "queue", &["a"]);
          assert_eq!(db.get(b"queue"), Err(WrongType));
     }

     #[test]
     fn set_replaces_a_list() {
          let db = Db::new();
          insert_list(&db, "queue", &["a"]);
          db.set(b"queue".to_vec(), b"now a string".to_vec());
          assert_eq!(db.get(b"queue"), Ok(Some(b"now a string".to_vec())));
     }

     #[test]
     fn exists_counts_lists_too() {
          let db = Db::new();
          insert_list(&db, "queue", &["a"]);
          assert_eq!(db.count_existing(&[b"queue".to_vec()]), 1);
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

          assert_eq!(databases.get(1).unwrap().get(b"name"), Ok(None));
          assert!(databases.get(15).is_some());
          assert!(databases.get(16).is_none());
     }

     #[test]
     fn clones_share_the_same_data() {
          // Each client task gets its own clone, and they must all see one store.
          let db = Db::new();
          let other_client = db.clone();
          other_client.set(b"name".to_vec(), b"Ada".to_vec());
          assert_eq!(db.get(b"name"), Ok(Some(b"Ada".to_vec())));
     }
}
