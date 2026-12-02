/// Computes the factorial of `n`, printing progress and yielding cooperatively on each step.
async fn fact_yielding(n: u32) -> u128 {
    let mut accum = 1_u128;
    for i in 0..=n {
        if i > 0 {
            accum = accum.saturating_mul(u128::from(i));
        }
        println!("i: {i} fact_{n}({i}): {accum}");
        if i < n {
            tokio::task::yield_now().await;
        }
    }
    accum
}

/// Computes the factorial of `n`, printing progress without yielding to the executor.
#[allow(clippy::unused_async)]
async fn fact_stiff(n: u32) -> u128 {
    let mut accum = 1_u128;
    for i in 0..=n {
        if i > 0 {
            accum = accum.saturating_mul(u128::from(i));
        }
        println!("i: {i} fact_{n}({i}): {accum}");
    }
    accum
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    // Poll both futures directly inside `tokio::select!` on a single-threaded runtime:
    // - `fact_yielding` cooperatively yields via `yield_now().await`, giving `fact_stiff` a turn.
    // - Dropping the losing future cleanly cancels it (whereas dropping a `JoinHandle` from
    //   `tokio::task::spawn` only detaches the task and leaves it running in the background).
    let answer = tokio::select! {
        fact_5 = fact_stiff(5) => fact_5,
        fact_10 = fact_yielding(10) => fact_10,
    };
    println!("Winning factorial result: {answer}");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn factorials_match_expected_values() {
        assert_eq!(fact_yielding(0).await, 1);
        assert_eq!(fact_stiff(0).await, 1);
        assert_eq!(fact_yielding(5).await, 120);
        assert_eq!(fact_stiff(5).await, 120);
        assert_eq!(fact_yielding(10).await, 3_628_800);
        assert_eq!(fact_stiff(10).await, 3_628_800);
    }
}
