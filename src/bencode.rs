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
                match Self::decode_inner(encoded, &mut dict_index) {
                    Ok(first) => {
                        match first {
                            BencodeValue::String(key) => {
                                let value = Self::decode_inner(encoded, &mut dict_index)?;
                                dict.insert(key, value);
                                if encoded[dict_index] == b'e' {
                                    break;
                                }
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
}

