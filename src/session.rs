//! What the server remembers about one connected client.

use crate::db::{Databases, Db};

pub struct Session {
     databases: Databases,
     /// The database this client uses. Every client starts on 0.
     selected: usize,
     /// Our spec only allows SELECT as the very first command after
     /// connecting. This is true until the first command has run.
     can_select: bool,
}

impl Session {
     pub fn new(databases: Databases) -> Self {
          Self {
               databases,
               selected: 0,
               can_select: true,
          }
     }

     /// Call after every command, even one that failed.
     /// From then on, SELECT is no longer allowed.
     pub fn finish_command(&mut self) {
          self.can_select = false;
     }

     /// The database this client's commands run on.
     pub fn db(&self) -> &Db {
          self.databases
               .get(self.selected)
               .expect("selected is always a valid index")
     }

     /// Switches this client to database `index`.
     pub fn select(&mut self, index: i64) -> Result<(), &'static str> {
          if !self.can_select {
               return Err("ERR SELECT is only allowed as the first command after connecting");
          }

          let valid = usize::try_from(index)
               .ok()
               .filter(|&i| self.databases.get(i).is_some());

          match valid {
               Some(index) => {
                    self.selected = index;
                    Ok(())
               }
               None => Err("ERR DB index is out of range"),
          }
     }
}

#[cfg(test)]
mod tests {
     use super::*;

     #[test]
     fn starts_on_database_0() {
          let databases = Databases::new();
          let session = Session::new(databases.clone());

          session.db().set(b"name".to_vec(), b"Ada".to_vec());
          assert_eq!(
               databases.get(0).unwrap().get(b"name"),
               Ok(Some(b"Ada".to_vec()))
          );
     }

     #[test]
     fn select_switches_database() {
          let databases = Databases::new();
          let mut session = Session::new(databases.clone());

          assert_eq!(session.select(15), Ok(()));
          session.db().set(b"name".to_vec(), b"Ada".to_vec());
          assert_eq!(
               databases.get(15).unwrap().get(b"name"),
               Ok(Some(b"Ada".to_vec()))
          );
          assert_eq!(databases.get(0).unwrap().get(b"name"), Ok(None));
     }

     #[test]
     fn select_rejects_indexes_out_of_range() {
          let mut session = Session::new(Databases::new());
          assert_eq!(session.select(16), Err("ERR DB index is out of range"));
          assert_eq!(session.select(-1), Err("ERR DB index is out of range"));
     }

     #[test]
     fn select_is_rejected_after_the_first_command() {
          let mut session = Session::new(Databases::new());
          session.finish_command(); // e.g. the client ran GET first

          assert_eq!(
               session.select(1),
               Err("ERR SELECT is only allowed as the first command after connecting")
          );
     }

     #[test]
     fn a_second_select_is_rejected_too() {
          let mut session = Session::new(Databases::new());
          assert_eq!(session.select(1), Ok(()));
          session.finish_command();

          assert_eq!(
               session.select(2),
               Err("ERR SELECT is only allowed as the first command after connecting")
          );
     }
}
