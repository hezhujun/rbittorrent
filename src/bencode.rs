use std::collections::BTreeMap;
use std::error::Error;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BencodeValue {
    Integer(i64),
    String(Vec<u8>),
    List(Vec<BencodeValue>),
    Dict(BTreeMap<Vec<u8>, BencodeValue>),
}

impl BencodeValue {
    // 输入必须是字典
    // 输出是 字典中 value 的起始索引和结束索引
    pub fn location_value(encoded: &[u8], target_key: &[u8]) -> Result<(usize, usize), Box<dyn Error>> {
        if encoded[0] != b'd' {
            return Err("input is not a dict".into());
        }
        // 不是完备的校验，可能 encoded 里面是字典+其他值
        if encoded[encoded.len() - 1] != b'e' {
            return Err("input is not a dict end".into());
        }
        let mut index = 1;
        let end_index = encoded.len() - 1;
        loop {
            if index >= end_index {
                return Err("invalid dict entry".into());
            }
            let (key, _, (value_start, value_end)) = Self::decode_dict_entry(encoded, &mut index)?;
            if key == target_key {
                return Ok((value_start, value_end));
            }
            if encoded[value_end] == b'e' {
                break;
            }
        }

        Err("key not found".into())
    }

    pub fn encode(&self) -> Vec<u8> {
        match self {
            BencodeValue::Integer(i) => {
                let mut encoded = Vec::new();
                encoded.push(b'i');
                encoded.extend(i.to_string().as_bytes());
                encoded.push(b'e');
                encoded
            }
            BencodeValue::String(s) => {
                let mut encoded = Vec::new();
                encoded.extend(s.len().to_string().as_bytes());
                encoded.push(b':');
                encoded.extend(s);
                encoded
            }
            BencodeValue::List(l) => {
                let mut encoded = Vec::new();
                encoded.push(b'l');
                for item in l {
                    encoded.extend(item.encode());
                }
                encoded.push(b'e');
                encoded
            }
            BencodeValue::Dict(d) => {
                let mut encoded = Vec::new();
                encoded.push(b'd');
                for (key, value) in d {
                    encoded.extend(BencodeValue::String(key.clone()).encode());
                    encoded.extend(value.encode());
                }
                encoded.push(b'e');
                encoded
            }
        }
    }

    pub fn decode(encoded: &[u8]) -> Result<Self, Box<dyn Error>> {
        let mut index = 0;
        Self::decode_inner(encoded, &mut index)
    }

    fn decode_inner(encoded: &[u8], index: &mut usize) -> Result<Self, Box<dyn Error>> {
        if *index >= encoded.len() {
            return Err("invalid value".into());
        }
        if encoded[*index] == b'i' {
            let mut integer_end = *index + 1;
            while integer_end < encoded.len() && encoded[integer_end] != b'e' {
                integer_end += 1;
            }
            if integer_end < encoded.len() && integer_end > (*index + 1) && encoded[integer_end] == b'e' {
                let integer = BencodeValue::decode_integer(encoded, *index + 1, integer_end)?;
                *index = integer_end + 1;
                Ok(BencodeValue::Integer(integer))
            } else {
                Err("invalid integer".into())
            }
        } else if encoded[*index] == b'l' {
            let mut list = Vec::new();
            let mut list_index = *index + 1;
            if encoded[list_index] == b'e' {
                *index = list_index + 1;
                return Ok(BencodeValue::List(list));
            }
            loop {
                match Self::decode_inner(encoded, &mut list_index) {
                    Ok(item) => {
                        list.push(item);
                        if encoded[list_index] == b'e' {
                            break;
                        }
                    }
                    Err(e) => {
                        return Err(e);
                    }
                }
            }
            if encoded[list_index] == b'e' {
                *index = list_index + 1;
                Ok(BencodeValue::List(list))
            } else {
                Err("invalid value".into())
            }
        } else if encoded[*index] == b'd' {
            let mut dict = BTreeMap::new();
            let mut dict_index = *index + 1;
            if encoded[dict_index] == b'e' {
                *index = dict_index + 1;
                return Ok(BencodeValue::Dict(dict));
            }
            loop {
                let (key, value, _) = Self::decode_dict_entry(encoded, &mut dict_index)?;
                dict.insert(key, value);
                if encoded[dict_index] == b'e' {
                    break;
                }
            }

            if encoded[dict_index] == b'e' {
                *index = dict_index + 1;
                Ok(BencodeValue::Dict(dict))
            } else {
                Err("invalid value".into())
            }
        } else {
            // string
            let mut colon_pos = *index + 1;
            while colon_pos < encoded.len() && encoded[colon_pos] != b':' {
                colon_pos += 1;
            }
            let size = BencodeValue::decode_integer(encoded, *index, colon_pos)?;
            let string_start = colon_pos + 1;
            let string_end = string_start + size as usize;
            if string_end > encoded.len() {
                return Err("invalid string".into());
            }
            *index = string_end;
            Ok(BencodeValue::String(encoded[string_start..string_end].to_vec()))
        }
    }

    fn decode_integer(encoded: &[u8], start: usize, end: usize) -> Result<i64, Box<dyn Error>> {
        if end > encoded.len() {
            return Err("invalid integer".into());
        }
        let integer_str = &encoded[start..end];
        let s = std::str::from_utf8(integer_str)
            .map_err(|_| "invalid utf8 in integer")?;
        s.parse::<i64>()
            .map_err(|_| "invalid integer".into())
    }

    fn decode_dict_entry(encoded: &[u8], index: &mut usize) -> Result<(Vec<u8>, BencodeValue, (usize, usize)), Box<dyn Error>> {
        if *index > encoded.len() {
            return Err("invalid dict entry".into());
        }
        let mut dict_index = index;
        loop {
            match Self::decode_inner(encoded, &mut dict_index) {
                Ok(first) => {
                    match first {
                        BencodeValue::String(key) => {
                            let value_start = *dict_index;
                            let value = Self::decode_inner(encoded, &mut dict_index)?;
                            let value_end = *dict_index;
                            return Ok((key, value, (value_start, value_end)));
                        }
                        _ => {
                            return Err("invalid dict key".into());
                        }
                    }
                }
                Err(e) => {
                    return Err(e);
                }
            }
        }
    }

}


#[cfg(test)]
mod test {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn test_encode_integer() {
        let value = BencodeValue::Integer(123);
        let encoded = value.encode();
        assert_eq!(encoded, b"i123e");

        let value = BencodeValue::Integer(-123);
        let encoded = value.encode();
        assert_eq!(encoded, b"i-123e");
    }

    #[test]
    fn test_encode_string() {
        let value = BencodeValue::String(b"hello".to_vec());
        let encoded = value.encode();
        assert_eq!(encoded, b"5:hello");
    }

    #[test]
    fn test_encode_list() {
        let value = BencodeValue::List(Vec::new());
        let encoded = value.encode();
        assert_eq!(encoded, b"le");

        let value = BencodeValue::List(vec![
            BencodeValue::Integer(123),
            BencodeValue::Integer(-123),
            BencodeValue::String(b"hello".to_vec()),
        ]);
        let encoded = value.encode();
        assert_eq!(encoded, b"li123ei-123e5:helloe");
    }

    #[test]
    fn test_encode_dict() {
        let value = BencodeValue::Dict(BTreeMap::new());
        let encoded = value.encode();
        assert_eq!(encoded, b"de");

        let mut dict = BTreeMap::new();
        dict.insert(b"a".to_vec(), BencodeValue::Integer(123));
        dict.insert(b"b".to_vec(), BencodeValue::Integer(-123));
        dict.insert(b"c".to_vec(), BencodeValue::String(b"hello".to_vec()));
        dict.insert(b"d".to_vec(), BencodeValue::List(vec![
            BencodeValue::Integer(123),
            BencodeValue::Integer(-123),
            BencodeValue::String(b"hello".to_vec()),
        ]));
        let value = BencodeValue::Dict(dict);
        let encoded = value.encode();
        assert_eq!(encoded, b"d1:ai123e1:bi-123e1:c5:hello1:dli123ei-123e5:helloee");

        let mut dict = BTreeMap::new();
        dict.insert(b"cow".to_vec(), BencodeValue::String(b"moo".to_vec()));
        dict.insert(b"spam".to_vec(), BencodeValue::String(b"eggs".to_vec()));
        let value = BencodeValue::Dict(dict);
        let encoded = value.encode();
        assert_eq!(encoded, b"d3:cow3:moo4:spam4:eggse");

        let mut dict = BTreeMap::new();
        dict.insert(b"spam".to_vec(), BencodeValue::List(vec![
            BencodeValue::String(b"a".to_vec()),
            BencodeValue::String(b"b".to_vec()),
        ]));
        let value = BencodeValue::Dict(dict);
        let encoded = value.encode();
        assert_eq!(encoded, b"d4:spaml1:a1:bee");
    }

    #[test]
    fn test_decode_integer() {
        let value = BencodeValue::Integer(123);
        let encoded = b"i123e";
        let decoded_value = BencodeValue::decode(encoded).unwrap();
        assert_eq!(decoded_value, value);

        let value = BencodeValue::Integer(-123);
        let encoded = b"i-123e";
        let decoded_value = BencodeValue::decode(encoded).unwrap();
        assert_eq!(decoded_value, value);
    }

    #[test]
    fn test_decode_string() {
        let value = BencodeValue::String(b"hello".to_vec());
        let encoded = b"5:hello";
        let decoded_value = BencodeValue::decode(encoded).unwrap();
        assert_eq!(decoded_value, value);
    }

    #[test]
    fn test_decode_list() {
        let value = BencodeValue::List(Vec::new());
        let encoded = b"le";
        let decoded_value = BencodeValue::decode(encoded).unwrap();
        assert_eq!(decoded_value, value);

        let value = BencodeValue::List(vec![
            BencodeValue::Integer(123),
            BencodeValue::Integer(-123),
            BencodeValue::String(b"hello".to_vec()),
        ]);
        let encoded = b"li123ei-123e5:helloe";
        let decoded_value = BencodeValue::decode(encoded).unwrap();
        assert_eq!(decoded_value, value);
    }

    #[test]
    fn test_decode_dict() {
        let value = BencodeValue::Dict(BTreeMap::new());
        let encoded = b"de";
        let decoded_value = BencodeValue::decode(encoded).unwrap();
        assert_eq!(decoded_value, value);

        let mut dict = BTreeMap::new();
        dict.insert(b"a".to_vec(), BencodeValue::Integer(123));
        dict.insert(b"b".to_vec(), BencodeValue::Integer(-123));
        dict.insert(b"c".to_vec(), BencodeValue::String(b"hello".to_vec()));
        dict.insert(b"d".to_vec(), BencodeValue::List(vec![
            BencodeValue::Integer(123),
            BencodeValue::Integer(-123),
            BencodeValue::String(b"hello".to_vec()),
        ]));
        let value = BencodeValue::Dict(dict);
        let encoded = b"d1:ai123e1:bi-123e1:c5:hello1:dli123ei-123e5:helloee";
        let decoded_value = BencodeValue::decode(encoded).unwrap();
        assert_eq!(decoded_value, value);

        let mut dict = BTreeMap::new();
        dict.insert(b"cow".to_vec(), BencodeValue::String(b"moo".to_vec()));
        dict.insert(b"spam".to_vec(), BencodeValue::String(b"eggs".to_vec()));
        let value = BencodeValue::Dict(dict);
        let encoded = b"d3:cow3:moo4:spam4:eggse";
        let decoded_value = BencodeValue::decode(encoded).unwrap();
        assert_eq!(decoded_value, value);

        let mut dict = BTreeMap::new();
        dict.insert(b"spam".to_vec(), BencodeValue::List(vec![
            BencodeValue::String(b"a".to_vec()),
            BencodeValue::String(b"b".to_vec()),
        ]));
        let value = BencodeValue::Dict(dict);
        let encoded = b"d4:spaml1:a1:bee";
        let decoded_value = BencodeValue::decode(encoded).unwrap();
        assert_eq!(decoded_value, value);
    }

    #[test]
    fn test_location_value_basic() {
        // 测试基本字典中的值定位
        let encoded = b"d1:ai123e1:bi-123ee";
        let (start, end) = BencodeValue::location_value(encoded, b"a").unwrap();
        assert_eq!(&encoded[start..end], b"i123e");
        
        let (start, end) = BencodeValue::location_value(encoded, b"b").unwrap();
        assert_eq!(&encoded[start..end], b"i-123e");
    }

    #[test]
    fn test_location_value_with_string() {
        // 测试包含字符串值的字典
        let encoded = b"d3:cow3:moo4:spam4:eggse";
        let (start, end) = BencodeValue::location_value(encoded, b"cow").unwrap();
        assert_eq!(&encoded[start..end], b"3:moo");
        
        let (start, end) = BencodeValue::location_value(encoded, b"spam").unwrap();
        assert_eq!(&encoded[start..end], b"4:eggs");
    }

    #[test]
    fn test_location_value_with_list() {
        // 测试包含列表值的字典
        let encoded = b"d4:spaml1:a1:bee";
        let (start, end) = BencodeValue::location_value(encoded, b"spam").unwrap();
        assert_eq!(&encoded[start..end], b"l1:a1:be");
    }

    #[test]
    fn test_location_value_nested_dict() {
        // 测试嵌套字典
        let encoded = b"d1:bd1:xi456eee";
        let (start, end) = BencodeValue::location_value(encoded, b"b").unwrap();
        // 验证返回的索引范围对应正确的完整 bencode 值
        assert_eq!(&encoded[start..end], b"d1:xi456ee");
        // 验证这个切片可以被正确解码为一个字典
        let decoded = BencodeValue::decode(&encoded[start..end]).unwrap();
        let mut expected_dict = BTreeMap::new();
        expected_dict.insert(b"x".to_vec(), BencodeValue::Integer(456));
        assert_eq!(decoded, BencodeValue::Dict(expected_dict));
    }

    #[test]
    fn test_location_value_key_not_found() {
        // 测试键不存在的情况
        let encoded = b"d1:ai123ee";
        let result = BencodeValue::location_value(encoded, b"z");
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().to_string(), "key not found");
    }

    #[test]
    fn test_location_value_not_a_dict() {
        // 测试输入不是字典的情况
        let encoded = b"i123e";
        let result = BencodeValue::location_value(encoded, b"a");
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().to_string(), "input is not a dict");
    }

    #[test]
    fn test_location_value_incomplete_dict() {
        // 测试不完整的字典编码（缺少值）
        let encoded = b"d1:a";
        let result = BencodeValue::location_value(encoded, b"a");
        assert!(result.is_err());
    }

    #[test]
    fn test_location_value_empty_dict() {
        // 测试空字典
        let encoded = b"de";
        let result = BencodeValue::location_value(encoded, b"a");
        assert!(result.is_err());
        assert_eq!(result.unwrap_err().to_string(), "invalid dict entry");
    }

    #[test]
    fn test_location_value_complex() {
        // 测试复杂结构
        let encoded = b"d1:ai123e1:bi-123e1:c5:hello1:dli123ei-123e5:helloee";
        
        let (start, end) = BencodeValue::location_value(encoded, b"a").unwrap();
        assert_eq!(&encoded[start..end], b"i123e");
        
        let (start, end) = BencodeValue::location_value(encoded, b"c").unwrap();
        assert_eq!(&encoded[start..end], b"5:hello");
        
        let (start, end) = BencodeValue::location_value(encoded, b"d").unwrap();
        assert_eq!(&encoded[start..end], b"li123ei-123e5:helloe");
    }
}

