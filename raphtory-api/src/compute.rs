/// Compute cumulative sum in parallel over `num_chunks` chunks
pub fn cum_sum(values: &mut [usize]) {
    let mut sum = 0;
    for v in values {
        sum += *v;
        *v = sum;
    }
}

#[cfg(test)]
mod test {
    use super::cum_sum;

    #[test]
    fn test_cum_sum() {
        let mut values: Vec<_> = (0..100).collect();
        cum_sum(&mut values);
        let mut cum_sum = 0;
        for (index, v) in values.into_iter().enumerate() {
            cum_sum += index;
            assert_eq!(v, cum_sum)
        }
    }
}
