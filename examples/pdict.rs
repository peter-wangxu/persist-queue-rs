//! Persistent dictionary: insert / get / update / remove across restarts.
use persist_queue::PDict;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct User {
    name: String,
    logins: u32,
}

fn main() -> Result<(), persist_queue::Error> {
    let dir = std::env::temp_dir().join("persist-queue-example-pdict");
    let _ = std::fs::remove_dir_all(&dir);

    {
        let pd = PDict::new(&dir, "users")?;
        pd.insert(
            "alice",
            &User {
                name: "Alice".into(),
                logins: 1,
            },
        )?;
        pd.insert(
            "bob",
            &User {
                name: "Bob".into(),
                logins: 7,
            },
        )?;
        pd.update([(
            "carol",
            &User {
                name: "Carol".into(),
                logins: 0,
            },
        )])?;
        println!("keys = {:?}, len = {}", pd.keys()?, pd.len()?);
    }
    // Reopen: the data survived.
    let pd = PDict::new(&dir, "users")?;
    let mut alice: User = pd.get_or(
        "alice",
        User {
            name: String::new(),
            logins: 0,
        },
    )?;
    alice.logins += 1;
    pd.insert("alice", &alice)?;
    println!("alice = {:?}", pd.get::<User>("alice")?);
    println!("removed bob = {:?}", pd.pop::<User>("bob")?);
    println!("contains bob = {}", pd.contains_key("bob")?);
    std::fs::remove_dir_all(&dir).ok();
    Ok(())
}
