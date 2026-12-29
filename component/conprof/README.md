# HTTP API

Use Dashboard's Continuous Profiling settings or its authenticated API for
writes. `DASHBOARD_API` points to the Dashboard API root (normally
`/dashboard/api`). Use private curl config files for authentication, with a
Dashboard bearer token for the first example and the existing NGM read header
for the direct read examples. Keep these credentials separate.

```shell
# Save a partial update through Dashboard with a write-capable account.
curl --config "$DASHBOARD_CURL_CONFIG" -H 'Content-Type: application/json' \
  -d '{"continuous_profiling":{"enable":false}}' \
  "$DASHBOARD_API/continuous_profiling/config"

# Read directly from NGM using X-Ng-Monitoring-Dashboard-Token.
curl --config "$NGM_CURL_CONFIG" "$NGM_URL/config"

# estimate size profile data size
curl --config "$NGM_CURL_CONFIG" "$NGM_URL/continuous_profiling/estimate_size?days=3"

# query group profiles

curl --config "$NGM_CURL_CONFIG" "$NGM_URL/continuous_profiling/group_profiles?begin_time=1634836900&end_time=1654836910"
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
curl --config "$NGM_CURL_CONFIG" "$NGM_URL/continuous_profiling/group_profile/detail?ts=1634836910"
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
curl --config "$NGM_CURL_CONFIG" "$NGM_URL/continuous_profiling/single_profile/view?ts=1634836910&profile_type=profile&component=tidb&address=10.0.1.21:10080" > profile

# view single profile data and specify data type
curl --config "$NGM_CURL_CONFIG" "$NGM_URL/continuous_profiling/single_profile/view?ts=1635480630&profile_type=profile&component=tidb&address=10.0.1.21:10080&data_format=protobuf"  > profile

# Download profile
curl --config "$NGM_CURL_CONFIG" "$NGM_URL/continuous_profiling/download?ts=1634836910" > d.zip

# Download profile data and specify data type
curl --config "$NGM_CURL_CONFIG" "$NGM_URL/continuous_profiling/download?ts=1635480630&data_format=protobuf" > d.zip

# Download single profile data by specify target
curl --config "$NGM_CURL_CONFIG" "$NGM_URL/continuous_profiling/download?ts=1639733820&profile_type=profile&component=pd&address=10.0.1.11:21379&data_format=protobuf" > profile.zip
```
