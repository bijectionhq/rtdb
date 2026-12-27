use super::model::F64;

pub fn rank_prefix<'a>(score: F64, id: &'a [u8], place: &'a [u8]) -> (std::cmp::Reverse<F64>, &'a [u8], &'a [u8]) {
    (std::cmp::Reverse(score), id, place)
}
