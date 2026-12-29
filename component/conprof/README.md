# HTTP API

Use a [read-only client certificate](../../docs/security/https.md).

```shell
ngm_read() {
  curl --cacert "$NGM_CA" --cert "$NGM_READER_CERT" --key "$NGM_READER_KEY" "$@"
}
# get current config
ngm_read https://ngm.example.internal:12020/config

# Modify configuration from Dashboard using an authorized write session.
# See the HTTPS guide for the audit and certificate requirements.

# estimate size profile data size
ngm_read https://ngm.example.internal:12020/continuous_profiling/estimate_size\?days\=3

# query group profiles

ngm_read "https://ngm.example.internal:12020/continuous_profiling/group_profiles?begin_time=1634836900&end_time=1654836910"
[
    {
        "ts": 1634836900,
        "profile_duration_secs": 5,
        "state": "success",
        "component_num": {
            "tidb": 1,
            "pd": 1,
            "tikv": 1,
            "tiflash": 0
        }
    },
    {
        "ts": 1634836910,
        "profile_duration_secs": 5,
        "state": "success",
        "component_num": {
            "tidb": 1,
            "pd": 1,
            "tikv": 1,
            "tiflash": 0
        }
    }
]

# query group profile detail.
ngm_read "https://ngm.example.internal:12020/continuous_profiling/group_profile/detail?ts=1634836910"
{
    "ts": 1634836910,
    "profile_duration_secs": 5,
    "state": "success",
    "target_profiles": [
        {
            "state": "success",
            "error": "",
            "profile_type": "profile",
            "target": {
                "component": "tikv",
                "address": "10.0.1.21:20180"
            }
        },
        {
            "state": "success",
            "error": "",
            "profile_type": "profile",
            "target": {
                "component": "pd",
                "address": "10.0.1.21:2379"
            }
        },
        {
            "state": "success",
            "error": "",
            "profile_type": "mutex",
            "target": {
                "component": "tidb",
                "address": "10.0.1.21:10080"
            }
        }
    ]
}

# view single profile data
ngm_read "https://ngm.example.internal:12020/continuous_profiling/single_profile/view?ts=1634836910&profile_type=profile&component=tidb&address=10.0.1.21:10080" > profile

# view single profile data and specify data type
ngm_read "https://ngm.example.internal:12020/continuous_profiling/single_profile/view?ts=1635480630&profile_type=profile&component=tidb&address=10.0.1.21:10080&data_format=protobuf"  > profile

# Download profile
ngm_read "https://ngm.example.internal:12020/continuous_profiling/download?ts=1634836910" > d.zip

# Download profile data and specify data type
ngm_read "https://ngm.example.internal:12020/continuous_profiling/download?ts=1635480630&data_format=protobuf" > d.zip

# Download single profile data by specify target
ngm_read "https://ngm.example.internal:12020/continuous_profiling/download?ts=1639733820&profile_type=profile&component=pd&address=10.0.1.11:21379&data_format=protobuf" > profile.zip
```
