use crate::{AsMemcachedValue, ErrorKind};
use crate::{Client, Error, Response, Status, Value};

use rustc_hash::FxHashMap;
use std::future::Future;
use tokio::io::AsyncWriteExt;

/// Trait defining ASCII protocol-specific methods for the Client.
pub trait AsciiProtocol {
    /// Gets the given key.
    ///
    /// If the key is found, `Some(Value)` is returned, describing the metadata and data of the key.
    ///
    /// Otherwise, [`Error`] is returned.
    fn get<K: AsRef<[u8]>>(&mut self, key: K)
        -> impl Future<Output = Result<Option<Value>, Error>>;

    /// Gets multiple keys.
    ///
    /// If any of the keys are found, a vector of [`Value`] will be returned.
    ///
    /// Otherwise, [`Error`] is returned.
    fn get_multi<I, K>(&mut self, keys: I) -> impl Future<Output = Result<Vec<Value>, Error>>
    where
        I: IntoIterator<Item = K>,
        K: AsRef<[u8]>;

    /// Gets the given keys.
    ///
    /// Deprecated: This is now an alias for `get_multi`, and  will be removed in the future.
    #[deprecated(
        since = "0.4.0",
        note = "This is now an alias for `get_multi`, and will be removed in the future."
    )]
    fn get_many<I, K>(&mut self, keys: I) -> impl Future<Output = Result<Vec<Value>, Error>>
    where
        I: IntoIterator<Item = K>,
        K: AsRef<[u8]>;

    /// Sets the given key.
    ///
    /// If `ttl` or `flags` are not specified, they will default to 0. If the value is set
    /// successfully, `()` is returned, otherwise [`Error`] is returned.
    fn set<K, V>(
        &mut self,
        key: K,
        value: V,
        ttl: Option<i64>,
        flags: Option<u32>,
    ) -> impl Future<Output = Result<(), Error>>
    where
        K: AsRef<[u8]>,
        V: AsMemcachedValue;

    /// Sets multiple keys and values through pipelined commands.
    ///
    /// If `ttl` or `flags` are not specified, they will default to 0. The same values for `ttl` and `flags` will be applied to each key.
    /// Returns a result with a HashMap of keys mapped to the result of the set operation, or an error.
    fn set_multi<'a, K, V>(
        &mut self,
        kv: &'a [(K, V)],
        ttl: Option<i64>,
        flags: Option<u32>,
    ) -> impl Future<Output = Result<FxHashMap<&'a K, Result<(), Error>>, Error>>
    where
        K: AsRef<[u8]> + Eq + std::hash::Hash + std::fmt::Debug,
        V: AsMemcachedValue;

    /// Add a key. If the value exists, Err(Protocol(NotStored)) is returned.
    fn add<K, V>(
        &mut self,
        key: K,
        value: V,
        ttl: Option<i64>,
        flags: Option<u32>,
    ) -> impl Future<Output = Result<(), Error>>
    where
        K: AsRef<[u8]>,
        V: AsMemcachedValue;

    /// Attempts to set the given key.
    ///
    /// If `ttl` or `flags` are not specified, they will default to 0. If the value is set
    /// successfully, `()` is returned, otherwise [`Error`] is returned.
    /// If cas is the same as the stored cas value, then this is like set.
    /// If not, then [`Error`] is returned.
    fn cas<K, V>(
        &mut self,
        key: K,
        value: V,
        ttl: Option<i64>,
        flags: Option<u32>,
        cas: u64,
    ) -> impl Future<Output = Result<(), Error>>
    where
        K: AsRef<[u8]>,
        V: AsMemcachedValue;

    /// Attempts to add multiple keys and values through pipelined commands.
    ///
    /// If `ttl` or `flags` are not specified, they will default to 0. The same values for `ttl` and `flags` will be applied to each key.
    /// Returns a result with a HashMap of keys mapped to the result of the add operation, or an error.
    fn add_multi<'a, K, V>(
        &mut self,
        kv: &'a [(K, V)],
        ttl: Option<i64>,
        flags: Option<u32>,
    ) -> impl Future<Output = Result<FxHashMap<&'a K, Result<(), Error>>, Error>>
    where
        K: AsRef<[u8]> + Eq + std::hash::Hash + std::fmt::Debug,
        V: AsMemcachedValue;

    /// Delete multiple keys
    fn delete_multi_no_reply<K>(&mut self, keys: &[K]) -> impl Future<Output = Result<(), Error>>
    where
        K: AsRef<[u8]>;

    /// Delete a key but don't wait for a reply.
    fn delete_no_reply<K>(&mut self, key: K) -> impl Future<Output = Result<(), Error>>
    where
        K: AsRef<[u8]>;

    /// Delete a key and wait for a reply.
    fn delete<K>(&mut self, key: K) -> impl Future<Output = Result<(), Error>>
    where
        K: AsRef<[u8]>;

    /// Increments the given key by the specified amount.
    /// Can overflow from the max value of u64 (18446744073709551615) -> 0.
    /// If the key does not exist, the server will return a KeyNotFound error.
    /// If the key exists but the value is non-numeric, the server will return a ClientError.
    fn increment<K>(&mut self, key: K, amount: u64) -> impl Future<Output = Result<u64, Error>>
    where
        K: AsRef<[u8]>;

    /// Increments the given key by the specified amount with no reply from the server.
    /// Can overflow from the max value of u64 (18446744073709551615) -> 0.
    /// Always returns () for a complete request, will not return any indication of success or failure.
    fn increment_no_reply<K>(
        &mut self,
        key: K,
        amount: u64,
    ) -> impl Future<Output = Result<(), Error>>
    where
        K: AsRef<[u8]>;

    /// Decrements the given key by the specified amount.
    /// Will not decrement the counter below 0.
    /// If the key does not exist, the server will return a KeyNotFound error.
    /// If the key exists but the value is non-numeric, the server will return a ClientError.
    fn decrement<K>(&mut self, key: K, amount: u64) -> impl Future<Output = Result<u64, Error>>
    where
        K: AsRef<[u8]>;

    /// Decrements the given key by the specified amount with no reply from the server.
    /// Will not decrement the counter below 0.
    /// Always returns () for a complete request, will not return any indication of success or failure.
    fn decrement_no_reply<K>(
        &mut self,
        key: K,
        amount: u64,
    ) -> impl Future<Output = Result<(), Error>>
    where
        K: AsRef<[u8]>;
}

impl AsciiProtocol for Client {
    async fn get<K: AsRef<[u8]>>(&mut self, key: K) -> Result<Option<Value>, Error> {
        let kr = Self::validate_key(key.as_ref())?;

        let mut operation = self.start_operation()?;

        operation
            .conn
            .write_all(&[b"get ", kr, b"\r\n"].concat())
            .await?;
        operation.conn.flush().await?;

        let response = operation.get_read_write_response().await?;
        operation.complete();

        match response {
            Response::Status(Status::NotFound) => Ok(None),
            Response::Status(s) => Err(s.into()),
            Response::Data(d) => d
                .map(|mut items| {
                    if items.len() != 1 {
                        Err(Status::Error(ErrorKind::Protocol(None)).into())
                    } else {
                        Ok(items.remove(0))
                    }
                })
                .transpose(),
            _ => Err(Error::Protocol(Status::Error(ErrorKind::Protocol(None)))),
        }
    }

    async fn get_multi<I, K>(&mut self, keys: I) -> Result<Vec<Value>, Error>
    where
        I: IntoIterator<Item = K>,
        K: AsRef<[u8]>,
    {
        let mut operation = self.start_operation()?;

        operation.conn.write_all(b"get").await?;
        for key in keys {
            let kr = key.as_ref();
            // Skip invalid keys, as overlength ones always were: a space or CRLF inside a key
            // would otherwise split it or start a second command on the wire.
            if !Self::is_valid_key(kr) {
                continue;
            }
            operation.conn.write_all(b" ").await?;
            operation.conn.write_all(kr).await?;
        }
        operation.conn.write_all(b"\r\n").await?;
        operation.conn.flush().await?;

        let response = operation.get_read_write_response().await?;
        operation.complete();

        match response {
            Response::Status(s) => Err(s.into()),
            Response::Data(d) => d.ok_or(Status::NotFound.into()),
            _ => Err(Status::Error(ErrorKind::Protocol(None)).into()),
        }
    }

    async fn get_many<I, K>(&mut self, keys: I) -> Result<Vec<Value>, Error>
    where
        I: IntoIterator<Item = K>,
        K: AsRef<[u8]>,
    {
        self.get_multi(keys).await
    }

    async fn set<K, V>(
        &mut self,
        key: K,
        value: V,
        ttl: Option<i64>,
        flags: Option<u32>,
    ) -> Result<(), Error>
    where
        K: AsRef<[u8]>,
        V: AsMemcachedValue,
    {
        let kr = Self::validate_key(key.as_ref())?;
        let vr = value.as_bytes();

        let mut operation = self.start_operation()?;

        operation.conn.write_all(b"set ").await?;
        operation.conn.write_all(kr).await?;

        let flags = flags.unwrap_or(0).to_string();
        operation.conn.write_all(b" ").await?;
        operation.conn.write_all(flags.as_ref()).await?;

        let ttl = ttl.unwrap_or(0).to_string();
        operation.conn.write_all(b" ").await?;
        operation.conn.write_all(ttl.as_ref()).await?;

        let vlen = vr.len().to_string();
        operation.conn.write_all(b" ").await?;
        operation.conn.write_all(vlen.as_ref()).await?;
        operation.conn.write_all(b"\r\n").await?;

        operation.conn.write_all(vr.as_ref()).await?;
        operation.conn.write_all(b"\r\n").await?;

        operation.conn.flush().await?;

        let response = operation.get_read_write_response().await?;
        if let Response::Status(status) = &response {
            Self::fail_on_rejected_line(status)?;
        }
        operation.complete();

        match response {
            Response::Status(Status::Stored) => Ok(()),
            Response::Status(s) => Err(s.into()),
            _ => Err(Status::Error(ErrorKind::Protocol(None)).into()),
        }
    }

    async fn set_multi<'a, K, V>(
        &mut self,
        kv: &'a [(K, V)],
        ttl: Option<i64>,
        flags: Option<u32>,
    ) -> Result<FxHashMap<&'a K, Result<(), Error>>, Error>
    where
        K: AsRef<[u8]> + Eq + std::hash::Hash + std::fmt::Debug,
        V: AsMemcachedValue,
    {
        // One `as_ref` call per key: the client writes the bytes that it checked, and reads a
        // reply for each key that it wrote.
        let keys: Vec<_> = kv
            .iter()
            .map(|(key, _)| Self::validate_key(key.as_ref()))
            .collect();

        let mut operation = self.start_operation()?;

        for ((_, value), key) in kv.iter().zip(&keys) {
            let Ok(kr) = key else {
                continue;
            };

            let vr = value.as_bytes();

            operation.conn.write_all(b"set ").await?;
            operation.conn.write_all(kr).await?;

            let flags = flags.unwrap_or(0).to_string();
            operation.conn.write_all(b" ").await?;
            operation.conn.write_all(flags.as_ref()).await?;

            let ttl = ttl.unwrap_or(0).to_string();
            operation.conn.write_all(b" ").await?;
            operation.conn.write_all(ttl.as_ref()).await?;

            let vlen = vr.len().to_string();
            operation.conn.write_all(b" ").await?;
            operation.conn.write_all(vlen.as_ref()).await?;
            operation.conn.write_all(b"\r\n").await?;

            operation.conn.write_all(vr.as_ref()).await?;
            operation.conn.write_all(b"\r\n").await?;
        }
        operation.conn.flush().await?;

        let results = operation.map_set_multi_responses(kv, keys).await?;
        operation.complete();

        Ok(results)
    }

    async fn cas<K, V>(
        &mut self,
        key: K,
        value: V,
        ttl: Option<i64>,
        flags: Option<u32>,
        cas: u64,
    ) -> Result<(), Error>
    where
        K: AsRef<[u8]>,
        V: AsMemcachedValue,
    {
        let kr = Self::validate_key(key.as_ref())?;
        let vr = value.as_bytes();

        let mut operation = self.start_operation()?;

        operation.conn.write_all(b"cas ").await?;
        operation.conn.write_all(kr).await?;

        let flags = flags.unwrap_or(0).to_string();
        operation.conn.write_all(b" ").await?;
        operation.conn.write_all(flags.as_ref()).await?;

        let ttl = ttl.unwrap_or(0).to_string();
        operation.conn.write_all(b" ").await?;
        operation.conn.write_all(ttl.as_ref()).await?;

        let vlen = vr.len().to_string();
        operation.conn.write_all(b" ").await?;
        operation.conn.write_all(vlen.as_ref()).await?;
        operation.conn.write_all(b"\r\n").await?;

        operation.conn.write_all(vr.as_ref()).await?;
        operation.conn.write_all(cas.to_string().as_ref()).await?;
        operation.conn.write_all(b"\r\n").await?;

        operation.conn.flush().await?;

        let response = operation.get_read_write_response().await?;
        if let Response::Status(status) = &response {
            Self::fail_on_rejected_line(status)?;
        }
        operation.complete();

        match response {
            Response::Status(Status::Stored) => Ok(()),
            Response::Status(s) => Err(s.into()),
            _ => Err(Status::Error(ErrorKind::Protocol(None)).into()),
        }
    }

    async fn add<K, V>(
        &mut self,
        key: K,
        value: V,
        ttl: Option<i64>,
        flags: Option<u32>,
    ) -> Result<(), Error>
    where
        K: AsRef<[u8]>,
        V: AsMemcachedValue,
    {
        let kr = Self::validate_key(key.as_ref())?;
        let vr = value.as_bytes();

        let mut operation = self.start_operation()?;

        operation.conn.write_all(b"add ").await?;
        operation.conn.write_all(kr).await?;

        let flags = flags.unwrap_or(0).to_string();
        operation.conn.write_all(b" ").await?;
        operation.conn.write_all(flags.as_ref()).await?;

        let ttl = ttl.unwrap_or(0).to_string();
        operation.conn.write_all(b" ").await?;
        operation.conn.write_all(ttl.as_ref()).await?;

        let vlen = vr.len().to_string();
        operation.conn.write_all(b" ").await?;
        operation.conn.write_all(vlen.as_ref()).await?;
        operation.conn.write_all(b"\r\n").await?;

        operation.conn.write_all(vr.as_ref()).await?;
        operation.conn.write_all(b"\r\n").await?;

        operation.conn.flush().await?;

        let response = operation.get_read_write_response().await?;
        if let Response::Status(status) = &response {
            Self::fail_on_rejected_line(status)?;
        }
        operation.complete();

        match response {
            Response::Status(Status::Stored) => Ok(()),
            Response::Status(s) => Err(s.into()),
            _ => Err(Status::Error(ErrorKind::Protocol(None)).into()),
        }
    }

    async fn add_multi<'a, K, V>(
        &mut self,
        kv: &'a [(K, V)],
        ttl: Option<i64>,
        flags: Option<u32>,
    ) -> Result<FxHashMap<&'a K, Result<(), Error>>, Error>
    where
        K: AsRef<[u8]> + Eq + std::hash::Hash + std::fmt::Debug,
        V: AsMemcachedValue,
    {
        // One `as_ref` call per key: the client writes the bytes that it checked, and reads a
        // reply for each key that it wrote.
        let keys: Vec<_> = kv
            .iter()
            .map(|(key, _)| Self::validate_key(key.as_ref()))
            .collect();

        let mut operation = self.start_operation()?;

        for ((_, value), key) in kv.iter().zip(&keys) {
            let Ok(kr) = key else {
                continue;
            };

            let vr = value.as_bytes();

            operation.conn.write_all(b"add ").await?;
            operation.conn.write_all(kr).await?;

            let flags = flags.unwrap_or(0).to_string();
            operation.conn.write_all(b" ").await?;
            operation.conn.write_all(flags.as_ref()).await?;

            let ttl = ttl.unwrap_or(0).to_string();
            operation.conn.write_all(b" ").await?;
            operation.conn.write_all(ttl.as_ref()).await?;

            let vlen = vr.len().to_string();
            operation.conn.write_all(b" ").await?;
            operation.conn.write_all(vlen.as_ref()).await?;
            operation.conn.write_all(b"\r\n").await?;

            operation.conn.write_all(vr.as_ref()).await?;
            operation.conn.write_all(b"\r\n").await?;
        }
        operation.conn.flush().await?;

        let results = operation.map_set_multi_responses(kv, keys).await?;
        operation.complete();

        Ok(results)
    }

    /// Delete a key but don't wait for a reply.
    async fn delete_no_reply<K>(&mut self, key: K) -> Result<(), Error>
    where
        K: AsRef<[u8]>,
    {
        let kr = Self::validate_key(key.as_ref())?;

        let mut operation = self.start_operation()?;

        operation
            .conn
            .write_all(&[b"delete ", kr, b" noreply\r\n"].concat())
            .await?;
        operation.conn.flush().await?;

        // Nothing is read back, so the operation is complete once the request is on the wire.
        operation.complete();
        Ok(())
    }

    /// Delete a key and wait for a reply
    async fn delete<K>(&mut self, key: K) -> Result<(), Error>
    where
        K: AsRef<[u8]>,
    {
        let kr = Self::validate_key(key.as_ref())?;

        let mut operation = self.start_operation()?;

        operation
            .conn
            .write_all(&[b"delete ", kr, b"\r\n"].concat())
            .await?;
        operation.conn.flush().await?;

        let response = operation.get_read_write_response().await?;
        operation.complete();

        match response {
            Response::Status(Status::Deleted) => Ok(()),
            Response::Status(s) => Err(s.into()),
            _ => Err(Status::Error(ErrorKind::Protocol(None)).into()),
        }
    }

    async fn delete_multi_no_reply<K>(&mut self, keys: &[K]) -> Result<(), Error>
    where
        K: AsRef<[u8]>,
    {
        let mut operation = self.start_operation()?;

        for key in keys {
            let kr = key.as_ref();
            if Self::validate_key(kr).is_err() {
                continue;
            }

            operation.conn.write_all(b"delete ").await?;
            operation.conn.write_all(kr).await?;
            operation.conn.write_all(b" noreply\r\n").await?;
        }
        operation.conn.flush().await?;

        operation.complete();
        Ok(())
    }

    async fn increment<K>(&mut self, key: K, amount: u64) -> Result<u64, Error>
    where
        K: AsRef<[u8]>,
    {
        let kr = Self::validate_key(key.as_ref())?;

        let mut operation = self.start_operation()?;

        operation
            .conn
            .write_all(&[b"incr ", kr, b" ", amount.to_string().as_bytes(), b"\r\n"].concat())
            .await?;
        operation.conn.flush().await?;

        let response = operation.get_read_write_response().await?;
        operation.complete();

        match response {
            Response::Status(s) => Err(s.into()),
            Response::IncrDecr(amount) => Ok(amount),
            _ => Err(Status::Error(ErrorKind::Protocol(None)).into()),
        }
    }

    async fn increment_no_reply<K>(&mut self, key: K, amount: u64) -> Result<(), Error>
    where
        K: AsRef<[u8]>,
    {
        let kr = Self::validate_key(key.as_ref())?;

        let mut operation = self.start_operation()?;

        operation
            .conn
            .write_all(
                &[
                    b"incr ",
                    kr,
                    b" ",
                    amount.to_string().as_bytes(),
                    b" noreply\r\n",
                ]
                .concat(),
            )
            .await?;
        operation.conn.flush().await?;

        operation.complete();
        Ok(())
    }

    async fn decrement<K>(&mut self, key: K, amount: u64) -> Result<u64, Error>
    where
        K: AsRef<[u8]>,
    {
        let kr = Self::validate_key(key.as_ref())?;

        let mut operation = self.start_operation()?;

        operation
            .conn
            .write_all(&[b"decr ", kr, b" ", amount.to_string().as_bytes(), b"\r\n"].concat())
            .await?;
        operation.conn.flush().await?;

        let response = operation.get_read_write_response().await?;
        operation.complete();

        match response {
            Response::Status(s) => Err(s.into()),
            Response::IncrDecr(amount) => Ok(amount),
            _ => Err(Status::Error(ErrorKind::Protocol(None)).into()),
        }
    }

    async fn decrement_no_reply<K>(&mut self, key: K, amount: u64) -> Result<(), Error>
    where
        K: AsRef<[u8]>,
    {
        let kr = Self::validate_key(key.as_ref())?;

        let mut operation = self.start_operation()?;

        operation
            .conn
            .write_all(
                &[
                    b"decr ",
                    kr,
                    b" ",
                    amount.to_string().as_bytes(),
                    b" noreply\r\n",
                ]
                .concat(),
            )
            .await?;
        operation.conn.flush().await?;

        operation.complete();
        Ok(())
    }
}
