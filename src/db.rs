//! The data store that every client shares.
//!
//! Each database's data sits behind one lock (`Mutex`). Each command takes the lock,
//! does all of its work, and releases it. So no two commands ever overlap:
//! each one happens at a single instant (while it holds the lock), which is
//! what makes the service linearizable.
//!
//! The line of clients waiting in BLPOP / BRPOP sits behind the same lock.
//! A push adds its items AND hands them to waiting clients before it lets go,
//! so nobody can sneak in between and take an item that a waiting client is owed.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::oneshot;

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

/// What BLPOP / BRPOP got when it asked for an item.
pub enum Popped {
     /// One of the lists had an item, so we took it straight away: (key, item).
     Item(Vec<u8>, Vec<u8>),
     /// All the lists were empty, so we joined the line. Call `Ticket::wait`.
     Waiting(Ticket),
}

/// The key a waiting client was served from, and the item it got.
type Served = (Vec<u8>, Vec<u8>);

/// Our place in the line of waiting clients, like a numbered ticket at a bakery.
/// One ticket stands in the line of every key the client waits on.
/// A push sends our item through `receiver`.
pub struct Ticket {
     db: Db,
     number: u64,
     receiver: oneshot::Receiver<Served>,
}

/// One database: a handle to a shared store. Cloning it is cheap: every clone points
/// at the same data (that's what the `Arc` is for).
#[derive(Clone, Default)]
pub struct Db {
     store: Arc<Mutex<Store>>,
}

/// Everything behind one database's lock.
#[derive(Default)]
struct Store {
     entries: HashMap<Vec<u8>, Value>,
     /// For each key, the ticket numbers of the clients waiting on it, oldest first.
     lines: HashMap<Vec<u8>, VecDeque<u64>>,
     /// The waiting clients, by ticket number.
     waiters: HashMap<u64, Waiter>,
     /// The number on the next ticket we hand out.
     next_ticket: u64,
}

/// A client waiting in BLPOP / BRPOP.
struct Waiter {
     /// Every key it waits on. Whichever gets an item first serves it.
     keys: Vec<Vec<u8>>,
     side: Side,
     /// Where to send the item. Sending wakes the client up.
     sender: oneshot::Sender<Served>,
}

impl Db {
     pub fn new() -> Self {
          Self::default()
     }

     /// The string stored at `key`. Fails if `key` holds a list.
     pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, WrongType> {
          let store = self.store.lock().unwrap();
          match store.entries.get(key) {
               None => Ok(None),
               Some(Value::String(value)) => Ok(Some(value.clone())),
               Some(Value::List(_)) => Err(WrongType),
          }
     }

     /// Stores a string at `key`, replacing whatever was there (even a list).
     pub fn set(&self, key: Vec<u8>, value: Vec<u8>) {
          let mut store = self.store.lock().unwrap();
          store.entries.insert(key, Value::String(value));
     }

     /// Adds `values` to the `side` end of the list at `key` (see `Store::push`),
     /// then hands items to clients waiting on `key`. Returns the list's length
     /// right after the push, before any waiting client took an item, like Redis.
     pub fn push(&self, key: Vec<u8>, values: Vec<Vec<u8>>, side: Side) -> Result<usize, WrongType> {
          let mut store = self.store.lock().unwrap();
          let length = store.push(key.clone(), values, side)?;
          store.serve_waiters(&key);
          Ok(length)
     }

     /// Looks at `keys` in order and takes an item from the `side` end of the
     /// first list that has one. If they're all empty, joins the line of every key.
     /// Both happen under one lock, so no push can slip in between.
     pub fn pop_or_wait(&self, keys: &[Vec<u8>], side: Side) -> Result<Popped, WrongType> {
          let mut store = self.store.lock().unwrap();
          for key in keys {
               if let Some(item) = store.pop(key, side)? {
                    return Ok(Popped::Item(key.clone(), item));
               }
          }

          let (sender, receiver) = oneshot::channel();
          let number = store.add_waiter(keys.to_vec(), side, sender);
          Ok(Popped::Waiting(Ticket {
               db: self.clone(),
               number,
               receiver,
          }))
     }

     /// Counts how many of `keys` exist. A key listed twice counts twice.
     /// All keys are checked under one lock, so the count is from one instant.
     pub fn count_existing(&self, keys: &[Vec<u8>]) -> usize {
          let store = self.store.lock().unwrap();
          keys.iter().filter(|key| store.entries.contains_key(*key)).count()
     }
}

impl Ticket {
     /// Waits until a push hands us an item. Gives up after `timeout`
     /// (`None` means wait forever) and then returns `None`.
     pub async fn wait(mut self, timeout: Option<Duration>) -> Option<Served> {
          let Some(timeout) = timeout else {
               return (&mut self.receiver).await.ok();
          };

          match tokio::time::timeout(timeout, &mut self.receiver).await {
               Ok(served) => served.ok(),
               Err(_time_is_up) => self.give_up(),
          }
     }

     /// Leaves the line after a timeout.
     ///
     /// There's a race: a push may have handed us an item just after the timer went off,
     /// but before we got here. So, under the lock, we check which happened first.
     fn give_up(&mut self) -> Option<Served> {
          let mut store = self.db.store.lock().unwrap();
          match store.remove_waiter(self.number) {
               // We were still in line: we really timed out.
               Some(_) => None,
               // We had already left the line, so a push served us. Take that item.
               None => self.receiver.try_recv().ok(),
          }
     }
}

/// A ticket that is thrown away leaves the line. That happens when the client
/// disconnects while it waits, so no push hands an item to a client that's gone.
/// (After the client was served or gave up, it's no longer in line and this does nothing.)
impl Drop for Ticket {
     fn drop(&mut self) {
          let mut store = self.db.store.lock().unwrap();
          store.remove_waiter(self.number);
     }
}

/// These run while the caller holds the lock.
impl Store {
     /// Adds `values` one by one to the `side` end of the list at `key`,
     /// creating the list if needed. Returns the list's new length.
     /// Fails if `key` holds a string.
     ///
     /// Pushing one by one to the left reverses the order, like real Redis:
     /// LPUSH list a b c gives the list [c, b, a].
     fn push(&mut self, key: Vec<u8>, values: Vec<Vec<u8>>, side: Side) -> Result<usize, WrongType> {
          let value = self
               .entries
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
     fn pop(&mut self, key: &[u8], side: Side) -> Result<Option<Vec<u8>>, WrongType> {
          let list = match self.entries.get_mut(key) {
               None => return Ok(None),
               Some(Value::String(_)) => return Err(WrongType),
               Some(Value::List(list)) => list,
          };

          let item = match side {
               Side::Left => list.pop_front(),
               Side::Right => list.pop_back(),
          };
          if list.is_empty() {
               self.entries.remove(key);
          }
          Ok(item)
     }

     /// Puts a new waiter at the back of the line of each of `keys`.
     /// Returns its ticket number.
     fn add_waiter(&mut self, keys: Vec<Vec<u8>>, side: Side, sender: oneshot::Sender<Served>) -> u64 {
          let number = self.next_ticket;
          self.next_ticket += 1;

          for key in &keys {
               let line = self.lines.entry(key.clone()).or_default();
               // A key listed twice still means one place in its line.
               if !line.contains(&number) {
                    line.push_back(number);
               }
          }
          self.waiters.insert(number, Waiter { keys, side, sender });
          number
     }

     /// Takes a waiter out of the lines of all its keys.
     /// Returns `None` if it already left.
     fn remove_waiter(&mut self, number: u64) -> Option<Waiter> {
          let waiter = self.waiters.remove(&number)?;
          for key in &waiter.keys {
               if let Some(line) = self.lines.get_mut(key) {
                    line.retain(|&n| n != number);
                    if line.is_empty() {
                         self.lines.remove(key);
                    }
               }
          }
          Some(waiter)
     }

     /// Hands items from the list at `key` to the clients waiting on it,
     /// oldest first, until the list or the line runs out.
     fn serve_waiters(&mut self, key: &[u8]) {
          loop {
               let Some(&number) = self.lines.get(key).and_then(|line| line.front()) else {
                    return; // nobody is waiting
               };
               let side = self.waiters[&number].side;
               let Ok(Some(item)) = self.pop(key, side) else {
                    return; // the list is empty
               };

               // Leaving every line means no other key can serve this client again.
               let waiter = self.remove_waiter(number).expect("the waiter is in line");
               // This can't fail: a client that stops waiting leaves the line
               // first (see `Drop for Ticket`), so whoever is in line is listening.
               let _ = waiter.sender.send((key.to_vec(), item));
          }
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
          let mut store = db.store.lock().unwrap();
          store.entries.insert(key.as_bytes().to_vec(), Value::List(list));
     }

     /// Reads the list at `key` straight from the store, front to back.
     fn list_at(db: &Db, key: &str) -> Vec<Vec<u8>> {
          let store = db.store.lock().unwrap();
          match store.entries.get(key.as_bytes()) {
               Some(Value::List(list)) => list.iter().cloned().collect(),
               other => panic!("expected a list, found {other:?}"),
          }
     }

     /// Asks for an item from `keys` and expects to wait for it.
     fn join_line(db: &Db, keys: &[&str], side: Side) -> Ticket {
          match db.pop_or_wait(&words(keys), side) {
               Ok(Popped::Waiting(ticket)) => ticket,
               Ok(Popped::Item(..)) => panic!("expected to wait, but got an item"),
               Err(WrongType) => panic!("expected to wait, but got WRONGTYPE"),
          }
     }

     /// What a client gets: the key it was served from, and the item.
     fn served(key: &str, item: &str) -> Option<Served> {
          Some((key.as_bytes().to_vec(), item.as_bytes().to_vec()))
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

     /// Asks for an item from `keys` and expects to get one straight away.
     fn pop_now(db: &Db, keys: &[&str], side: Side) -> Option<Served> {
          match db.pop_or_wait(&words(keys), side) {
               Ok(Popped::Item(key, item)) => Some((key, item)),
               _ => None,
          }
     }

     #[test]
     fn pop_takes_from_the_chosen_end() {
          let db = Db::new();
          insert_list(&db, "q", &["a", "b", "c"]);
          assert_eq!(pop_now(&db, &["q"], Side::Left), served("q", "a"));
          assert_eq!(pop_now(&db, &["q"], Side::Right), served("q", "c"));
          assert_eq!(list_at(&db, "q"), words(&["b"]));
     }

     #[test]
     fn popping_the_last_item_deletes_the_key() {
          let db = Db::new();
          insert_list(&db, "q", &["a"]);
          assert_eq!(pop_now(&db, &["q"], Side::Left), served("q", "a"));
          assert_eq!(db.count_existing(&[b"q".to_vec()]), 0);
     }

     #[test]
     fn pop_on_a_string_is_wrong_type() {
          let db = Db::new();
          db.set(b"name".to_vec(), b"Ada".to_vec());
          assert!(matches!(db.pop_or_wait(&words(&["name"]), Side::Left), Err(WrongType)));
     }

     #[test]
     fn pop_takes_from_the_first_key_that_has_items() {
          let db = Db::new();
          insert_list(&db, "second", &["b"]);
          insert_list(&db, "third", &["c"]);
          assert_eq!(
               pop_now(&db, &["first", "second", "third"], Side::Left),
               served("second", "b")
          );
          assert_eq!(list_at(&db, "third"), words(&["c"]));
     }

     #[tokio::test]
     async fn a_push_hands_its_item_to_the_waiting_client() {
          let db = Db::new();
          let ticket = join_line(&db, &["q"], Side::Left);

          // The push still reports the length it made, like Redis...
          assert_eq!(db.push(b"q".to_vec(), words(&["a"]), Side::Right), Ok(1));
          // ...but the item went straight to the waiting client, not into the list.
          assert_eq!(db.count_existing(&[b"q".to_vec()]), 0);
          assert_eq!(ticket.wait(None).await, served("q", "a"));
     }

     #[tokio::test]
     async fn waiting_clients_are_served_oldest_first() {
          let db = Db::new();
          let first = join_line(&db, &["q"], Side::Left);
          let second = join_line(&db, &["q"], Side::Left);

          db.push(b"q".to_vec(), words(&["a", "b", "c"]), Side::Right).unwrap();

          assert_eq!(first.wait(None).await, served("q", "a"));
          assert_eq!(second.wait(None).await, served("q", "b"));
          // Nobody else was waiting, so "c" stays in the list.
          assert_eq!(list_at(&db, "q"), words(&["c"]));
     }

     #[tokio::test]
     async fn a_client_waiting_on_several_keys_is_served_once() {
          let db = Db::new();
          let ticket = join_line(&db, &["x", "y"], Side::Left);

          db.push(b"y".to_vec(), words(&["from y"]), Side::Right).unwrap();
          assert_eq!(ticket.wait(None).await, served("y", "from y"));

          // The client left the line of "x" too, so this item stays in the list.
          db.push(b"x".to_vec(), words(&["from x"]), Side::Right).unwrap();
          assert_eq!(list_at(&db, "x"), words(&["from x"]));
     }

     #[tokio::test]
     async fn waiting_times_out_and_leaves_the_line() {
          let db = Db::new();
          let ticket = join_line(&db, &["q"], Side::Left);
          assert_eq!(ticket.wait(Some(Duration::from_millis(10))).await, None);

          // A later push isn't handed to the client that gave up.
          db.push(b"q".to_vec(), words(&["a"]), Side::Right).unwrap();
          assert_eq!(list_at(&db, "q"), words(&["a"]));
     }

     #[test]
     fn a_push_just_before_giving_up_still_counts() {
          // The timer has gone off, but a push served us before we took the lock.
          let db = Db::new();
          let mut ticket = join_line(&db, &["q"], Side::Left);
          db.push(b"q".to_vec(), words(&["a"]), Side::Right).unwrap();

          assert_eq!(ticket.give_up(), served("q", "a"));
     }

     #[tokio::test]
     async fn a_client_that_disconnects_leaves_the_line() {
          let db = Db::new();
          let gone = join_line(&db, &["q"], Side::Left);
          let still_here = join_line(&db, &["q"], Side::Left);

          drop(gone); // what happens to the ticket when its client disconnects
          db.push(b"q".to_vec(), words(&["a"]), Side::Right).unwrap();

          assert_eq!(still_here.wait(None).await, served("q", "a"));
     }

     #[test]
     fn a_disconnected_client_does_not_take_items() {
          let db = Db::new();
          drop(join_line(&db, &["q"], Side::Left));

          db.push(b"q".to_vec(), words(&["a"]), Side::Right).unwrap();
          assert_eq!(list_at(&db, "q"), words(&["a"]));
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
