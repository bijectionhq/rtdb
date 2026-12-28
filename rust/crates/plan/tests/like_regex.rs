use rtdb_plan::{Expr, ScalarId};
use rtdb_storage_encoding::logical::{LogicalType as L, ScalarType as S};

fn like_regex_sig(types: &[L]) -> rtdb_value::error::Result<L> {
    let args = types.iter().enumerate().map(|(index, data_type)| Expr::Parameter { index, data_type: data_type.clone() }).collect();
    Expr::call(ScalarId::LikeRegex, args).map(|expr| expr.data_type())
}

#[test]
fn regex_search_requires_three_utf8_legs_unless_the_selected_tuple_is_null() {
    let text = L::Scalar(S::Utf8);
    assert_eq!(like_regex_sig(&[text.clone(),text.clone(),text.clone()]).unwrap(),L::Scalar(S::Bool));
    assert_eq!(like_regex_sig(&[text.clone().maybe(),text.clone(),text.clone()]).unwrap(),L::Scalar(S::Bool).maybe());
    for types in [vec![],vec![text.clone(),text.clone()],vec![text.clone();4],vec![text.clone(),text.clone(),L::Scalar(S::I64)],vec![text.clone().maybe(),L::Scalar(S::I64),text.clone()]] {
        assert_eq!(like_regex_sig(&types).unwrap_err().code.name,"rtdb.lang/function-type-mismatch");
    }
    for types in [vec![L::Null,text.clone(),text.clone()],vec![text.clone(),L::Null,text.clone()],vec![text.clone(),text.clone(),L::Null]] {
        assert_eq!(like_regex_sig(&types).unwrap(),L::Null);
    }
    assert_eq!(like_regex_sig(&[L::Nothing,L::Null,text]).unwrap(),L::Nothing);
}
