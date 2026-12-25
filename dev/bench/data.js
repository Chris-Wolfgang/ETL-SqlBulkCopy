window.BENCHMARK_DATA = {
  "lastUpdate": 1798157064150,
  "repoUrl": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy",
  "entries": {
    "BenchmarkDotNet": [
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "ce39349543acd91872e8cc2daabf0f45dae6e152",
          "message": "Merge pull request #182 from Chris-Wolfgang/protected/v0.4.0-workflows\n\nci: benchmarks + zizmor gate — protected-only PR ahead of v0.4.0",
          "timestamp": "2026-07-16T15:57:24-04:00",
          "tree_id": "223ecde65b156a75e0e893ddde8b33428774a249",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/ce39349543acd91872e8cc2daabf0f45dae6e152"
        },
        "date": 1784231980066,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 73232.94868977864,
            "unit": "ns",
            "range": "± 614.9470724827244"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7146633.700520833,
            "unit": "ns",
            "range": "± 63072.957358423584"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.380099818110466,
            "unit": "ns",
            "range": "± 0.24519962648021604"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6644853924711546,
            "unit": "ns",
            "range": "± 0.0016150938478617022"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 12.781451483567556,
            "unit": "ns",
            "range": "± 0.0797644656824689"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 6.981499095757802,
            "unit": "ns",
            "range": "± 0.03656264470623601"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.745085450510184,
            "unit": "ns",
            "range": "± 0.031109082338352176"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10895.859680175781,
            "unit": "ns",
            "range": "± 54.60787623748772"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "00f8c2b978c06d538a3ec44bc9d30f493ebfe5b4",
          "message": "Merge pull request #183 from Chris-Wolfgang/vNext\n\nrelease: v0.4.0",
          "timestamp": "2026-07-16T16:16:06-04:00",
          "tree_id": "6c92cf6c9fc490fe7efc8de62b0587c60064f94d",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/00f8c2b978c06d538a3ec44bc9d30f493ebfe5b4"
        },
        "date": 1784233114657,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 76474.72680664062,
            "unit": "ns",
            "range": "± 1050.0794861001805"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7417131.575520833,
            "unit": "ns",
            "range": "± 180547.3038422599"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 7.468239165842533,
            "unit": "ns",
            "range": "± 0.016600346061341847"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.8438654541969299,
            "unit": "ns",
            "range": "± 0.2041121233683688"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.537619481484095,
            "unit": "ns",
            "range": "± 0.05644194493125195"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 7.758208741744359,
            "unit": "ns",
            "range": "± 0.060679681350749484"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.702940861384074,
            "unit": "ns",
            "range": "± 0.0007944797233096277"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 12195.821111043295,
            "unit": "ns",
            "range": "± 317.1035723638065"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "4c6521949730da813e109cbdcc2ebf593b813400",
          "message": "Merge pull request #196 from Chris-Wolfgang/dependabot/github_actions/github-actions-693826a35f\n\nbuild(deps): bump the github-actions group with 6 updates",
          "timestamp": "2026-07-27T17:40:16-04:00",
          "tree_id": "4c9a51761701ec15e7a0fd60a679c1175deb2730",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/4c6521949730da813e109cbdcc2ebf593b813400"
        },
        "date": 1785188559303,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 73056.08768717448,
            "unit": "ns",
            "range": "± 555.3082985219985"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7122104.283854167,
            "unit": "ns",
            "range": "± 25827.33780178142"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.125954180955887,
            "unit": "ns",
            "range": "± 0.012746979895355262"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6665406773487726,
            "unit": "ns",
            "range": "± 0.0029444877020593646"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 12.96039683620135,
            "unit": "ns",
            "range": "± 0.062308850805879314"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 12.7639608780543,
            "unit": "ns",
            "range": "± 1.301417147649083"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.7623995219667754,
            "unit": "ns",
            "range": "± 0.035831277188034964"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10564.464579264322,
            "unit": "ns",
            "range": "± 12.535777378146674"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "0564627d0df0f9bd190bc8ce19621a513b7c2b47",
          "message": "Merge pull request #197 from Chris-Wolfgang/dependabot/nuget/dotnet-dependencies-fd4bd7f9c6\n\nBump the dotnet-dependencies group with 5 updates",
          "timestamp": "2026-07-27T17:58:50-04:00",
          "tree_id": "49c946243fea9b0f821df97405494b47846f58ce",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/0564627d0df0f9bd190bc8ce19621a513b7c2b47"
        },
        "date": 1785189684641,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 75875.04622395833,
            "unit": "ns",
            "range": "± 614.6157717466609"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7290926.3125,
            "unit": "ns",
            "range": "± 19429.75927046989"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 7.772583946585655,
            "unit": "ns",
            "range": "± 0.0066713320406912085"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6195074071486791,
            "unit": "ns",
            "range": "± 0.18800062802807072"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.149497965971628,
            "unit": "ns",
            "range": "± 0.13528886846881094"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 7.770555292566617,
            "unit": "ns",
            "range": "± 0.1431534648046935"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.8137561877568562,
            "unit": "ns",
            "range": "± 0.045550195485140714"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 11744.738141377768,
            "unit": "ns",
            "range": "± 5.187821292328933"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "94ad09f8b64618bf301448e68a510f7f129d9e78",
          "message": "Merge pull request #221 from Chris-Wolfgang/vNext\n\nRelease v0.5.0 — source-generated AOT accessors + CI hardening",
          "timestamp": "2026-08-08T11:48:10-04:00",
          "tree_id": "08976c92085aa1ace3dfe66c9659593f46feac12",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/94ad09f8b64618bf301448e68a510f7f129d9e78"
        },
        "date": 1786204249324,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 73883.5908203125,
            "unit": "ns",
            "range": "± 672.9794464945958"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7239488.770833333,
            "unit": "ns",
            "range": "± 36528.06185353468"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 7.4829752792914705,
            "unit": "ns",
            "range": "± 0.008621707818276479"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.8518557374676069,
            "unit": "ns",
            "range": "± 0.19540684654884363"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.5563625395298,
            "unit": "ns",
            "range": "± 0.3613535922530209"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 7.772440083324909,
            "unit": "ns",
            "range": "± 0.11355288632114334"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.7859518267214298,
            "unit": "ns",
            "range": "± 0.004619791333407303"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 12025.568349202475,
            "unit": "ns",
            "range": "± 39.96280531711449"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "d2e70158026e5d7d616de967a0bed36b92b41e19",
          "message": "Merge pull request #222 from Chris-Wolfgang/fix/inherited-generated-getter\n\nfix: generated getter lookup for inherited [BulkCopyable] properties",
          "timestamp": "2026-08-08T12:31:08-04:00",
          "tree_id": "d43593ef397e273d507dfcac859f03c0fa2c47dc",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/d2e70158026e5d7d616de967a0bed36b92b41e19"
        },
        "date": 1786206820197,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 86750.35860188802,
            "unit": "ns",
            "range": "± 652.1834340507343"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 9049166.9375,
            "unit": "ns",
            "range": "± 50341.2223840062"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 7.0780878365039825,
            "unit": "ns",
            "range": "± 0.1116202142678759"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 1.2089689026276271,
            "unit": "ns",
            "range": "± 0.005697443306882114"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.063624312480291,
            "unit": "ns",
            "range": "± 0.25668514402564224"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 7.049000859260559,
            "unit": "ns",
            "range": "± 0.012421936871189171"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.2983278185129166,
            "unit": "ns",
            "range": "± 0.03207492963269152"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 9281.115458170572,
            "unit": "ns",
            "range": "± 162.88843290353194"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "dd8da13e0350193530293979dcb9efa8b3068f1d",
          "message": "Merge pull request #225 from Chris-Wolfgang/fix/generator-doc-summary\n\ndocs: correct generator descriptor summary (nested tables)",
          "timestamp": "2026-08-08T12:47:50-04:00",
          "tree_id": "75fb0e7d616cb5e0a2e44e16c2fcbc94b7b8a480",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/dd8da13e0350193530293979dcb9efa8b3068f1d"
        },
        "date": 1786207809939,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 75723.78470865886,
            "unit": "ns",
            "range": "± 1847.404521911052"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7160463.776041667,
            "unit": "ns",
            "range": "± 34150.00223410499"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.122320880492529,
            "unit": "ns",
            "range": "± 0.012531902883739711"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6631886040170988,
            "unit": "ns",
            "range": "± 0.0018659383861393867"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 12.83258056640625,
            "unit": "ns",
            "range": "± 0.07315772731707622"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 14.907039513190588,
            "unit": "ns",
            "range": "± 0.8331568197663197"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.7464327613512673,
            "unit": "ns",
            "range": "± 0.03371135846674573"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10535.44491068522,
            "unit": "ns",
            "range": "± 0.5672768964109762"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "eb83f0ab19d1d8ed747ffce924af363977d594c4",
          "message": "Merge pull request #227 from Chris-Wolfgang/feat/support-dry-run\n\nfeat: ISupportDryRun on SqlBulkCopyLoader (#121)",
          "timestamp": "2026-08-09T15:55:17-04:00",
          "tree_id": "2439745a05051bddedc21bea7f07b5a2024e7207",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/eb83f0ab19d1d8ed747ffce924af363977d594c4"
        },
        "date": 1786305475470,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 65300.5683186849,
            "unit": "ns",
            "range": "± 574.9954953857426"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 6192069.239583333,
            "unit": "ns",
            "range": "± 78733.93307604459"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 5.495927602052689,
            "unit": "ns",
            "range": "± 0.09643031467713861"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.656199686229229,
            "unit": "ns",
            "range": "± 0.12796281841257662"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 10.622960458199183,
            "unit": "ns",
            "range": "± 0.23346128630419166"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 5.684947421153386,
            "unit": "ns",
            "range": "± 0.12877908690308285"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.8294359544912975,
            "unit": "ns",
            "range": "± 0.021602790579879114"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 7748.9074783325195,
            "unit": "ns",
            "range": "± 126.93612006342293"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "1737cfcd67de8124e1b00204976677bcdc18d043",
          "message": "Merge pull request #228 from Chris-Wolfgang/docs/txn-examples-and-dryrun\n\ndocs: transaction-control examples (#217) + dry-run README note",
          "timestamp": "2026-08-09T17:01:59-04:00",
          "tree_id": "62381536c03e6928d019132b5702b3406caf94a8",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/1737cfcd67de8124e1b00204976677bcdc18d043"
        },
        "date": 1786309467472,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 76597.3848470052,
            "unit": "ns",
            "range": "± 327.1297486650393"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7389332.34375,
            "unit": "ns",
            "range": "± 34116.135892702274"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.391562094291052,
            "unit": "ns",
            "range": "± 0.015792393987906495"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.663954516251882,
            "unit": "ns",
            "range": "± 0.014365772553997078"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.567543377478918,
            "unit": "ns",
            "range": "± 0.1349960641836608"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 14.114603757858276,
            "unit": "ns",
            "range": "± 0.4285993421042096"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.7248854214946427,
            "unit": "ns",
            "range": "± 0.0018185291322231935"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 11588.040079752604,
            "unit": "ns",
            "range": "± 207.8229413152931"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "ada89d0b2165465cac15e9aace3f3c92ff003ce4",
          "message": "Merge pull request #230 from Chris-Wolfgang/chore/pkgvalidation-baseline-0.5.0\n\nchore: bump PackageValidation baseline to 0.5.0 (post-release)",
          "timestamp": "2026-08-09T21:18:27-04:00",
          "tree_id": "a337e4473b3901913fd8be43054e1d9b97e4a77f",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/ada89d0b2165465cac15e9aace3f3c92ff003ce4"
        },
        "date": 1786324845958,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 79784.57751464844,
            "unit": "ns",
            "range": "± 1694.36943004772"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7431469.40625,
            "unit": "ns",
            "range": "± 51328.46789505602"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.24125832815965,
            "unit": "ns",
            "range": "± 0.17280633369482035"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6785468608140945,
            "unit": "ns",
            "range": "± 0.013013683888839977"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 14.67307049036026,
            "unit": "ns",
            "range": "± 0.4251198463275627"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 13.255679170290628,
            "unit": "ns",
            "range": "± 0.9036459892640082"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.720708886782328,
            "unit": "ns",
            "range": "± 0.006694394119194869"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 11461.53416188558,
            "unit": "ns",
            "range": "± 372.4382657090721"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "ad448df5849a02e583d76f0a6b7c915367182e07",
          "message": "Merge pull request #261 from Chris-Wolfgang/vNext\n\nRelease 0.6.0",
          "timestamp": "2026-08-12T20:31:31-04:00",
          "tree_id": "f175c2936220326e1a7c3f423e7aa74485ee9728",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/ad448df5849a02e583d76f0a6b7c915367182e07"
        },
        "date": 1786581234574,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 77210.79870605469,
            "unit": "ns",
            "range": "± 234.91786812868762"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7517283.778645833,
            "unit": "ns",
            "range": "± 83656.41026731675"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.111568426092466,
            "unit": "ns",
            "range": "± 0.008035762498124413"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6612821569045385,
            "unit": "ns",
            "range": "± 0.0033387566678574282"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 12.957351018985113,
            "unit": "ns",
            "range": "± 0.05778194977683185"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 15.689265916744867,
            "unit": "ns",
            "range": "± 0.878368898750592"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.7251300886273384,
            "unit": "ns",
            "range": "± 0.008615474679693187"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10622.496047973633,
            "unit": "ns",
            "range": "± 36.80364251784241"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "972793bf8c196d37890fe5d43aabb122c8dbef09",
          "message": "Merge pull request #265 from Chris-Wolfgang/chore/pkgvalidation-baseline-0.6.0-v2\n\nchore: bump PackageValidation baseline 0.5.0 -> 0.6.0 (post-release)",
          "timestamp": "2026-08-12T21:27:12-04:00",
          "tree_id": "9dd02789ae2df4a1253766ae7d3f1adbeaa8eb4c",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/972793bf8c196d37890fe5d43aabb122c8dbef09"
        },
        "date": 1786584584028,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 90666.53023274739,
            "unit": "ns",
            "range": "± 344.3756692546741"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 9423789.6875,
            "unit": "ns",
            "range": "± 57779.33344851883"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 6.951484476526578,
            "unit": "ns",
            "range": "± 0.05367471235297203"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 1.0819644778966904,
            "unit": "ns",
            "range": "± 0.0004898397279285951"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 12.046142041683197,
            "unit": "ns",
            "range": "± 0.08222470879915228"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 6.580554624398549,
            "unit": "ns",
            "range": "± 0.08364494568317128"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.3020185033480325,
            "unit": "ns",
            "range": "± 0.025336114053617898"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 9595.412170410156,
            "unit": "ns",
            "range": "± 98.23760308446307"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "cf0c589c35fe8380fdd0e42706ac441d5c72bae9",
          "message": "Merge pull request #271 from Chris-Wolfgang/vNext\n\nRelease 0.7.0",
          "timestamp": "2026-08-14T07:59:33-04:00",
          "tree_id": "97a4963fd78e2fd349a20fab00fdc8e9073e257f",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/cf0c589c35fe8380fdd0e42706ac441d5c72bae9"
        },
        "date": 1786708913234,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 79095.21610514323,
            "unit": "ns",
            "range": "± 586.692692460388"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7489375.729166667,
            "unit": "ns",
            "range": "± 28693.060320686403"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.159408787886301,
            "unit": "ns",
            "range": "± 0.027808912626776733"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.666482704381148,
            "unit": "ns",
            "range": "± 0.004837284424428658"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 12.969779272874197,
            "unit": "ns",
            "range": "± 0.10258438700277143"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 16.283306578795116,
            "unit": "ns",
            "range": "± 0.5751150938488822"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.725408859550953,
            "unit": "ns",
            "range": "± 0.0028264312551333636"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10720.284968058268,
            "unit": "ns",
            "range": "± 65.20925267441238"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "e36628696b2eef4c7e19c8cc95abc625aa465958",
          "message": "Merge pull request #273 from Chris-Wolfgang/fix/assemblyversion-0.7.0\n\nfix: bump AssemblyVersion/FileVersion to 0.7.0",
          "timestamp": "2026-08-14T08:35:22-04:00",
          "tree_id": "6b2fb42850fd6ee27c1a070d4b6148580449bee0",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/e36628696b2eef4c7e19c8cc95abc625aa465958"
        },
        "date": 1786711075303,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 78846.43294270833,
            "unit": "ns",
            "range": "± 976.4132965007019"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7674410.729166667,
            "unit": "ns",
            "range": "± 10571.83940074791"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 7.456977461775144,
            "unit": "ns",
            "range": "± 0.003651491566663531"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.5229473536213239,
            "unit": "ns",
            "range": "± 0.22246973086442987"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.505004664262136,
            "unit": "ns",
            "range": "± 0.19649019795549214"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 7.503371179103851,
            "unit": "ns",
            "range": "± 0.3430037650847477"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.0491672133406005,
            "unit": "ns",
            "range": "± 0.003995715802739961"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 12044.395365397135,
            "unit": "ns",
            "range": "± 330.7215290149921"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "a20d5f4ea9d5e2cefce3fa4f4022c1bf6a8193b3",
          "message": "Merge pull request #274 from Chris-Wolfgang/chore/baseline-0.7.0\n\nchore: bump PackageValidationBaselineVersion to 0.7.0",
          "timestamp": "2026-08-14T15:21:16-04:00",
          "tree_id": "4c07d0f0f05da034956b16ae188af9cc7a4bf54f",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/a20d5f4ea9d5e2cefce3fa4f4022c1bf6a8193b3"
        },
        "date": 1786735422875,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 78155.19474283855,
            "unit": "ns",
            "range": "± 796.8160403679019"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7493048.46875,
            "unit": "ns",
            "range": "± 17211.18651992314"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.230550080537796,
            "unit": "ns",
            "range": "± 0.08557953439086226"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.7722278734048208,
            "unit": "ns",
            "range": "± 0.12454421152989877"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 12.944409598906836,
            "unit": "ns",
            "range": "± 0.05908269818416002"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 16.562500456968944,
            "unit": "ns",
            "range": "± 1.3367736100188572"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.7239862556258836,
            "unit": "ns",
            "range": "± 0.0011542682851596133"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10877.528788248697,
            "unit": "ns",
            "range": "± 129.60778726538123"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "34947b877d127898440607dbebd584b039bb6df7",
          "message": "Merge pull request #278 from Chris-Wolfgang/dependabot/nuget/dotnet-dependencies-f0d6a19fe6\n\nBump the dotnet-dependencies group with 7 updates",
          "timestamp": "2026-08-19T12:11:19-04:00",
          "tree_id": "9c954be33ab8e3768891fc879e9802ea16c19a16",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/34947b877d127898440607dbebd584b039bb6df7"
        },
        "date": 1787156052482,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 78960.42655436198,
            "unit": "ns",
            "range": "± 532.7113829859911"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7621373.390625,
            "unit": "ns",
            "range": "± 8860.216706708914"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 7.649363279342651,
            "unit": "ns",
            "range": "± 0.012508748229687533"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0,
            "unit": "ns",
            "range": "± 0"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.538799405097961,
            "unit": "ns",
            "range": "± 0.09187541252792027"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 8.744152093927065,
            "unit": "ns",
            "range": "± 0.4701236440759325"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.7837495505809784,
            "unit": "ns",
            "range": "± 0.0006512616850529503"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 12065.699513753256,
            "unit": "ns",
            "range": "± 68.51316733399065"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "19fe599cccb46bd57ebe6e7bdd3c933dd514a5bf",
          "message": "Merge pull request #286 from Chris-Wolfgang/vNext\n\nRelease v0.7.1 — 999 → 0 code-scanning alerts (drop-in PATCH)",
          "timestamp": "2026-08-22T15:06:48-04:00",
          "tree_id": "5379121228371e1b24d3c52e785b1514cd6de04a",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/19fe599cccb46bd57ebe6e7bdd3c933dd514a5bf"
        },
        "date": 1787425762198,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 81734.16251627605,
            "unit": "ns",
            "range": "± 1155.8176339689685"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7623187.619791667,
            "unit": "ns",
            "range": "± 2333.8618691219576"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 7.801013479630153,
            "unit": "ns",
            "range": "± 0.009616223114552876"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.030512763808170956,
            "unit": "ns",
            "range": "± 0.0026430485004718916"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.895976603031158,
            "unit": "ns",
            "range": "± 0.1048856811973013"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 6.401508102814357,
            "unit": "ns",
            "range": "± 0.122760219639093"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.138751675685247,
            "unit": "ns",
            "range": "± 0.006608480913826788"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 12099.76166788737,
            "unit": "ns",
            "range": "± 92.58913017046682"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "b227285837f8e1570cc52a304ccb4fb3959b56fa",
          "message": "Merge pull request #291 from Chris-Wolfgang/vNext\n\nRelease v0.7.2 — post-v0.7.1 alert cleanup (30 → 0)",
          "timestamp": "2026-08-23T09:52:19-04:00",
          "tree_id": "eee9c7fae29b7078a2afeb8da7abb2a2c861734e",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/b227285837f8e1570cc52a304ccb4fb3959b56fa"
        },
        "date": 1787493279057,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 80614.86474609375,
            "unit": "ns",
            "range": "± 479.79937400930146"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7699112.46875,
            "unit": "ns",
            "range": "± 15254.263120929469"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 7.831474348902702,
            "unit": "ns",
            "range": "± 0.07338883708099854"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.8394185428818067,
            "unit": "ns",
            "range": "± 0.2035600542979072"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 14.219717035690943,
            "unit": "ns",
            "range": "± 0.13653184542211033"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 6.916635577877362,
            "unit": "ns",
            "range": "± 0.25602246125444955"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.0473960960904756,
            "unit": "ns",
            "range": "± 0.0037201609902237157"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 12123.727663675943,
            "unit": "ns",
            "range": "± 35.900620202738935"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "843209fb3d6fd41f1afebd78143b7c2c32bcb24f",
          "message": "Merge pull request #293 from Chris-Wolfgang/chore/baseline-0.7.2\n\nchore(pack): advance PackageValidation baseline to 0.7.2",
          "timestamp": "2026-08-23T15:41:05-04:00",
          "tree_id": "96d7eed5aa90b5f7ca89f0b1ac7036b1f5ac8ac7",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/843209fb3d6fd41f1afebd78143b7c2c32bcb24f"
        },
        "date": 1787514207429,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 80027.62670898438,
            "unit": "ns",
            "range": "± 297.4507350551344"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7650687.236979167,
            "unit": "ns",
            "range": "± 24840.48691697774"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 7.504176164666812,
            "unit": "ns",
            "range": "± 0.12001070485738"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.8895547340313593,
            "unit": "ns",
            "range": "± 0.2452553265291902"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.123201409975687,
            "unit": "ns",
            "range": "± 0.2889904867906921"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 7.53842677672704,
            "unit": "ns",
            "range": "± 0.6793452186603002"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.125576987862587,
            "unit": "ns",
            "range": "± 0.08947013387832853"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 11698.830098470053,
            "unit": "ns",
            "range": "± 74.6284399106023"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "7a36a80a0ce9b769b0e8ebabfa387f425f3efe1b",
          "message": "Release v0.8.0 — SqlBulkCopyLoaderOptions<T> record and the options constructor; 13 setters deprecated (#313)\n\n* chore(analyzers): resolve 4 post-v0.7.2 residuals — record PrintMembers + RecordCount disable-pair (#263)\n\nFresh scan on main after v0.7.2 tag surfaced 4 alerts I missed:\n\n3 x RS0016 — record-inherent PrintMembers() overrides. Records\nauto-generate BOTH ToString() AND PrintMembers() (the latter is a\nprotected virtual/override that ToString delegates to). v0.7.2 tracked\nToString but not PrintMembers. This is exactly the class of trap\nreference_record_publicapi_needs_tostring_too flags — \"The build is\nthe ground truth\"; I should have re-built after the ToString fold to\nenumerate remaining record members. Added to PublicAPI.Unshipped.txt:\n  - override Wolfgang.Etl.SqlBulkCopy.SqlBulkCopyReport.PrintMembers(...)\n  - virtual Wolfgang.Etl.SqlBulkCopy.PostLoadActionParameters.PrintMembers(...)\n  - virtual Wolfgang.Etl.SqlBulkCopy.PreLoadActionParameters.PrintMembers(...)\n\n1 x UnusedAutoPropertyAccessor.Global — ShadowWorkloads.RecordCount.set.\nThe inline `// ReSharper disable once UnusedAutoPropertyAccessor.Global`\ncomment I added in #289 sat two lines above the property; the\nintervening [Params(...)] attribute meant the `once` scope applied to\nthe attribute line, not the property. Replaced with an explicit\ndisable/restore pair around both the attribute and the property.\n\nZero behavior change; releases as PATCH in the next cycle.\n\nRefs #263.\n\nCo-Authored-By: Claude Opus 4.7 <noreply@anthropic.com>\n\n* feat: make logger an optional trailing ctor parameter, defaulting to NullLogger\n\nAligns SqlBulkCopyLoader<T> with the fleet-wide constructor convention (logger\nalways last, always optional) already followed by Etl-DbClient.\n\n  (SqlConnection, ILogger<T> logger)\n    -> (SqlConnection, ILogger<T>? logger = null)\n\nnull (or omitted) now resolves to NullLogger.Instance instead of throwing\nArgumentNullException.\n\nNot a breaking change: the parameter list is unchanged, so the emitted\nsignature is identical. Release build with TreatWarningsAsErrors is clean and\nPackageValidation passes, so the PublicAPI.Shipped.txt entry was corrected in\nplace rather than recorded as an add/remove pair.\n\nThe 4-parameter (SqlConnection, SqlBulkCopyOptions, SqlTransaction?, ILogger<T>?)\nconstructor already conformed and is untouched, as is the 1-argument\n(SqlConnection) constructor - removing the latter would be a binary break, since\noptional-argument defaults are baked in at the caller's compile time.\n\nNo new ambiguity: (SqlConnection) still wins overload resolution for a\nsingle-argument call because all of its parameters have a corresponding\nargument, and SqlBulkCopyOptions is an enum so an ILogger argument is not\nconvertible to it.\n\nTest: the one test asserting a null logger throws now asserts the NullLogger\ncontract. All suites pass in Release with TreatWarningsAsErrors across every\ntarget framework (331 unit per TFM, plus fuzz / snapshots / concurrency /\nintegration / doc-examples).\n\nRefs Chris-Wolfgang/ETL-SqlBulkCopy#252\n\nCo-Authored-By: Claude Opus 4.8 <noreply@anthropic.com>\n\n* chore: put the logger last on the internal test-injection ctor\n\nApplies Rule 6 of the fleet constructor standard: the logger is the final\nparameter on EVERY constructor, internal ones included.\n\n  internal SqlBulkCopyLoader(wrapperFactory, ILogger? logger,\n                             IProgressTimer? timer, ISqlCommandExecutor? executor = null)\n    -> internal SqlBulkCopyLoader(wrapperFactory, IProgressTimer? timer,\n                                  ISqlCommandExecutor? executor = null, ILogger? logger = null)\n\nThis constructor injects a second test dependency after the timer, so the\nlogger moves past both rather than merely swapping with the timer - the rule is\n\"logger last\", not \"logger second-to-last\".\n\nInternal-only: no public API change, no PublicAPI entry, no consumer impact and\nnothing to deprecate. Call sites across six test files updated, covering both\nthe 3-argument and 4-argument forms; the logger is now passed by name to keep\nthe intent obvious at each site.\n\nAll suites pass in Release with TreatWarningsAsErrors across every target\nframework - 331 unit tests per TFM, plus fuzz, snapshots and concurrency.\n\nCo-Authored-By: Claude Opus 4.8 <noreply@anthropic.com>\n\n* feat(options): SqlBulkCopyLoaderOptions<T> : LoaderOptions and the options constructor (ADR-0009, part 1)\n\nA new options record for the loader, which had no options type at all:\nevery settable property has a { get; init; } member of the same name\nand default (docs lifted from the loader), BulkCopyOptions carries the\nSqlBulkCopyOptions flags, and the record derives from LoaderOptions so\nReportingInterval / SkipItemCount / MaximumItemCount / ErrorPolicy are\nconfigured there too.\n\nDestinationTableName / DestinationSchemaName sit on the record (nullable\noverrides with an attribute fallback, so configuration, not identity);\nthe SqlTransaction stays a constructor parameter, like DbClient's\nDbTransaction. That settles the two #303 design questions and #252.\n\nNew (connection, options = null, transaction = null, logger = null)\nconstructor chaining base(options) is the single initialization path;\nthe three public constructors and the internal test-injection one chain\ninto it. ApplyOptions copies members in declaration order so the\nsetters' own range checks fire at construction. Public signatures are\nunchanged.\n\nISupportDryRun dropped (removed in 0.24); CompatibilitySuppressions.xml\nnew here (CP0008 x5). Family 0.23.2 -> 0.24.0. PublicAPI: 38 entries;\n25 pre-existing unrecorded record members left out, tracked in #310.\nDry-run contract test on the non-generic TestKit base;\nSqlBulkCopyLoaderOptionsRecordTests adds 10 cases. Setters stay live;\npart 2 deprecates them.\n\nCo-Authored-By: Claude Opus 5 <noreply@anthropic.com>\n\n* feat(options): deprecate the 13 setters, move every caller onto the record, README + migration guide (ADR-0009, part 2) (#312)\n\nThe setter of each configurable SqlBulkCopyLoader<T> property is\n[Obsolete] on the accessor (reads stay clean), pointing at\nSqlBulkCopyLoaderOptions<T>; ApplyOptions writes them under one CS0618\npragma as the supported replacement.\n\nEvery internal caller moves onto the record: 45 object-initializer\nsites across the unit / integration / mutation / dry-run tests, the AOT\nquickstart and the shadow-workload benchmark, folded one site at a time\nwith a balanced-brace scanner and reviewed in the diff. The CreateSut\nhelpers take an optional record so the configure-then-run facts pass it\ninstead of assigning after construction; the seven facts that exercise\nthe setters themselves sit under a single pragma region and retire with\nthem.\n\nREADME \"Configuring the loader\" + quick start on the record; docfx\ngetting-started examples; class-level example. docs/migrations/\nv0.7-to-v0.8.md is the first guide here. CHANGELOG Deprecated. No\nPublicAPI text change.\n\nCo-authored-by: Claude Opus 5 <noreply@anthropic.com>\n\n* release: v0.8.0\n\nSqlBulkCopyLoaderOptions<T> record and the options constructor; 13 setters deprecated MINOR bump from v0.7.2: new public surface (options records inheriting the Abstractions 0.24.0 base records, new constructors) and new [Obsolete] markers; no removals.\n\nCo-Authored-By: Claude Opus 5 <noreply@anthropic.com>\n\n* fix(tools): GcProfileWorkload configures the loader through the record (CS0618 under TreatWarningsAsErrors)\n\ntools/GcProfileWorkload is not in the solution, so #312's fold missed it; Stage 1 on the release PR builds it and failed on the two deprecated setters.\n\nCo-Authored-By: Claude Opus 5 <noreply@anthropic.com>\n\n* fix: FileVersion 0.8.0; docs, README, migration wording; SqlClient guard on the record tests; indentation (review on #313)\n\n- FileVersion follows Version and AssemblyVersion on the 0.x line (ADR-0005).\n- Internal ctor <param> tags in declaration order; SqlBulkCopyLoaderOptions remark\n  no longer claims BulkCopyOptions mirrors a loader property.\n- Migration guide: \"no loader member is removed\" and names the ISupportDryRun\n  removal; README common-pattern bullets configure through the record.\n- SqlBulkCopyLoaderOptionsRecordTests constructs SqlConnection behind the same\n  constructibility guard as SqlBulkCopyLoaderTests ([SkippableFact]).\n- PostActionIntegrationTests options block re-indented (fold artifact).\n\nCo-Authored-By: Claude Opus 5 <noreply@anthropic.com>\n\n---------\n\nCo-authored-by: Claude Opus 4.7 <noreply@anthropic.com>",
          "timestamp": "2026-09-16T21:32:58-04:00",
          "tree_id": "51e8a546b7a0f06dad61685ea134aefae3d5708d",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/7a36a80a0ce9b769b0e8ebabfa387f425f3efe1b"
        },
        "date": 1789608935349,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 81887.67659505208,
            "unit": "ns",
            "range": "± 661.7379930335466"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7607596.815104167,
            "unit": "ns",
            "range": "± 189101.080041947"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.208730970819792,
            "unit": "ns",
            "range": "± 0.10632295728589845"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.3492332473397255,
            "unit": "ns",
            "range": "± 0.00446170923769402"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.614786426226297,
            "unit": "ns",
            "range": "± 0.14845393841424567"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 16.418104102214176,
            "unit": "ns",
            "range": "± 2.271808937825086"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.7253767400979996,
            "unit": "ns",
            "range": "± 0.006298675521219419"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 11354.881871541342,
            "unit": "ns",
            "range": "± 149.752926631191"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "159a3c9fdda224f7e1ccec21f83e9f713c12f536",
          "message": "ci: pin every workflow action to a commit SHA with an exact # vX.Y.Z comment (#314)\n\nRan repo-template's scripts/pin-actions.ps1 -PinTags: tag references become\nSHA pins and major-only comments (# v7) become the exact tag on the pinned\ncommit (# v7.0.1), so zizmor's ref-version-mismatch stops firing when the\nmajor tag moves on. Only the ref/comment text changed. Dependabot keeps the\nprecision it finds, so this stays converted.\n\n51 already exact, 40 line(s) rewritten, 0 tag reference(s), 0 pinned SHA(s) with no tag\n\nRefs Chris-Wolfgang/repo-template#447\n\nCo-authored-by: Chris Wolfgang <cwolfgan@ptd.net>\nCo-authored-by: Claude Opus 5 <noreply@anthropic.com>",
          "timestamp": "2026-09-16T22:55:56-04:00",
          "tree_id": "f1fcd290fd13bf8709332b7386dc694e7bf3d150",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/159a3c9fdda224f7e1ccec21f83e9f713c12f536"
        },
        "date": 1789613898829,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 66976.99430338542,
            "unit": "ns",
            "range": "± 426.30246649158255"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 6046303.65625,
            "unit": "ns",
            "range": "± 91252.16825052598"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 6.0715134516358376,
            "unit": "ns",
            "range": "± 0.004394845775537243"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.3508137396226327,
            "unit": "ns",
            "range": "± 0.15685030274196426"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 10.31837291518847,
            "unit": "ns",
            "range": "± 0.1792463327504402"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 6.236482592920463,
            "unit": "ns",
            "range": "± 0.22986009092585818"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.5213800917069118,
            "unit": "ns",
            "range": "± 0.24073696260590677"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 9631.705683390299,
            "unit": "ns",
            "range": "± 160.47712665534786"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "531587646d79c0066bb854f749678346bd045a90",
          "message": "chore(pack): advance PackageValidation baseline to 0.8.0 (#315)\n\nv0.8.0 is published and indexed on nuget.org; CompatibilitySuppressions.xml regenerated against it (the ADR-0009 entries were one-release-lived and are now pruned, as PackageValidation requires).\n\nCo-authored-by: Claude Opus 5 <noreply@anthropic.com>",
          "timestamp": "2026-09-17T13:54:31-04:00",
          "tree_id": "69f52a286173d2db2e451b0424eea6448ae9b653",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/531587646d79c0066bb854f749678346bd045a90"
        },
        "date": 1789667834465,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 79868.10888671875,
            "unit": "ns",
            "range": "± 397.0870352935394"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7650435.302083333,
            "unit": "ns",
            "range": "± 16252.592135395731"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.182711581389109,
            "unit": "ns",
            "range": "± 0.09418575733111911"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.40708021198709804,
            "unit": "ns",
            "range": "± 0.0953064807652278"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 14.247888704140982,
            "unit": "ns",
            "range": "± 0.12263923330006711"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 6.657509182890256,
            "unit": "ns",
            "range": "± 0.07417066224889408"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.7355752189954123,
            "unit": "ns",
            "range": "± 0.01013806406028692"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 12129.222854614258,
            "unit": "ns",
            "range": "± 144.99740738366097"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "0c4f5c78de7d83f3149564e37159652af4a4a8b3",
          "message": "fix(tfm): ship net5.0/net6.0/net7.0 assemblies (inherited init-setter modreq hazard) (#319)\n\n* fix(test): restore test discovery on netcoreapp3.1 and net5.0\n\nSame defect as Chris-Wolfgang/Etl-Csv#254 and Chris-Wolfgang/ETL-FixedWidth#336: xunit.runner.visualstudio 2.8.2 ships build/lib assets for net462 and net6.0 only, so the netcoreapp3.1 and net5.0 slots loaded no test adapter and ran zero tests (\"No test is available\") while the suite still read as clean. Pin 2.4.5 on those two slots, 2.8.2 elsewhere, both capped below 3.0.0.\n\nCo-Authored-By: Claude Opus 5 <noreply@anthropic.com>\n\n* test: skip the SkippableFact-based tests on netcoreapp3.1 instead of failing them\n\nRestoring discovery on netcoreapp3.1 surfaced 14 failures in the two SkippableFact-based classes: Xunit.SkippableFact probes SupportedOSPlatformAttribute while building each test case, and that type is .NET 5+, so on 3.1 the case fails during initialisation before the test (or its own Skip.IfNot guard) runs. Bumping to 1.5.85 does not change it. On netcoreapp3.1 only, alias SkippableFact/SkippableTheory to Fact/Theory subclasses that carry a Skip reason; the tests still run on the other twelve target frameworks.\n\nCo-Authored-By: Claude Opus 5 <noreply@anthropic.com>\n\n* test: only the connection-dependent tests keep [SkippableFact]\n\nReview catch on #318: the netcoreapp3.1 alias skipped every SkippableFact test in the file, including two that never touch SqlConnection (SqlBulkCopyLoaderOptions_derives_from_LoaderOptions, Internal_constructor_applies_the_record_too). Those are plain [Fact] again and run on all thirteen target frameworks; 11 connection-dependent cases keep the alias.\n\nCo-Authored-By: Claude Opus 5 <noreply@anthropic.com>\n\n* fix(tfm): ship net5.0/net6.0/net7.0 assemblies — inherited init setters would fail on .NET 5-7\n\nWolfgang.Etl.Abstractions ships per-runtime assemblies, and an init-only setter's IsExternalInit modreq has a different identity in its netstandard2.0 build (internal polyfill) and its net5.0+ builds (System.Runtime). This package's netstandard2.0 assembly is compiled against the former but, on .NET 5/6/7, runs beside the latter, so any write to an inherited options-record property from this assembly throws MissingMethodException — the defect Etl-Csv 0.9.0 hit in its release gate (Chris-Wolfgang/Etl-Csv#287). Nothing in this repo writes one today; the extra targets make it impossible to reintroduce. Same remedy as Abstractions, Etl-DbClient and Etl-Csv.\n\nCo-Authored-By: Claude Opus 5 <noreply@anthropic.com>\n\n* docs: changelog fragment instead of a CHANGELOG.md edit; framework lists in README and the docfx guide\n\nCo-Authored-By: Claude Opus 5 <noreply@anthropic.com>\n\n---------\n\nCo-authored-by: Claude Opus 5 <noreply@anthropic.com>",
          "timestamp": "2026-09-17T19:53:03-04:00",
          "tree_id": "af222bca5363a4810ab9c27e5dddc4d6c01915b2",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/0c4f5c78de7d83f3149564e37159652af4a4a8b3"
        },
        "date": 1789689332826,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 77662.33435058594,
            "unit": "ns",
            "range": "± 215.37962832133425"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7629202.015625,
            "unit": "ns",
            "range": "± 38727.1011948054"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 7.47278293967247,
            "unit": "ns",
            "range": "± 0.047336774296022"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.7256197606523832,
            "unit": "ns",
            "range": "± 0.0022822885798090054"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.347455044587454,
            "unit": "ns",
            "range": "± 0.11561531364945465"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 7.318750205139319,
            "unit": "ns",
            "range": "± 0.24948471113176932"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.7847177957495053,
            "unit": "ns",
            "range": "± 0.0040243687593609035"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 11686.231399536133,
            "unit": "ns",
            "range": "± 4.613461257839862"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "a4486ad59dfc32891ce6c449c3e55b3bc77e2204",
          "message": "chore(publicapi): record the synthesized record members; per-TFM split for the covariant <Clone>$ lines (#320)\n\n* fix(test): restore test discovery on netcoreapp3.1 and net5.0\n\nSame defect as Chris-Wolfgang/Etl-Csv#254 and Chris-Wolfgang/ETL-FixedWidth#336: xunit.runner.visualstudio 2.8.2 ships build/lib assets for net462 and net6.0 only, so the netcoreapp3.1 and net5.0 slots loaded no test adapter and ran zero tests (\"No test is available\") while the suite still read as clean. Pin 2.4.5 on those two slots, 2.8.2 elsewhere, both capped below 3.0.0.\n\nCo-Authored-By: Claude Opus 5 <noreply@anthropic.com>\n\n* test: skip the SkippableFact-based tests on netcoreapp3.1 instead of failing them\n\nRestoring discovery on netcoreapp3.1 surfaced 14 failures in the two SkippableFact-based classes: Xunit.SkippableFact probes SupportedOSPlatformAttribute while building each test case, and that type is .NET 5+, so on 3.1 the case fails during initialisation before the test (or its own Skip.IfNot guard) runs. Bumping to 1.5.85 does not change it. On netcoreapp3.1 only, alias SkippableFact/SkippableTheory to Fact/Theory subclasses that carry a Skip reason; the tests still run on the other twelve target frameworks.\n\nCo-Authored-By: Claude Opus 5 <noreply@anthropic.com>\n\n* test: only the connection-dependent tests keep [SkippableFact]\n\nReview catch on #318: the netcoreapp3.1 alias skipped every SkippableFact test in the file, including two that never touch SqlConnection (SqlBulkCopyLoaderOptions_derives_from_LoaderOptions, Internal_constructor_applies_the_record_too). Those are plain [Fact] again and run on all thirteen target frameworks; 11 connection-dependent cases keep the alias.\n\nCo-Authored-By: Claude Opus 5 <noreply@anthropic.com>\n\n* fix(tfm): ship net5.0/net6.0/net7.0 assemblies — inherited init setters would fail on .NET 5-7\n\nWolfgang.Etl.Abstractions ships per-runtime assemblies, and an init-only setter's IsExternalInit modreq has a different identity in its netstandard2.0 build (internal polyfill) and its net5.0+ builds (System.Runtime). This package's netstandard2.0 assembly is compiled against the former but, on .NET 5/6/7, runs beside the latter, so any write to an inherited options-record property from this assembly throws MissingMethodException — the defect Etl-Csv 0.9.0 hit in its release gate (Chris-Wolfgang/Etl-Csv#287). Nothing in this repo writes one today; the extra targets make it impossible to reintroduce. Same remedy as Abstractions, Etl-DbClient and Etl-Csv.\n\nCo-Authored-By: Claude Opus 5 <noreply@anthropic.com>\n\n* docs: changelog fragment instead of a CHANGELOG.md edit; framework lists in README and the docfx guide\n\nCo-Authored-By: Claude Opus 5 <noreply@anthropic.com>\n\n* chore(publicapi): record the synthesized record members that shipped unrecorded; per-TFM split for the covariant <Clone>$ lines\n\nRS0016 is muzzled by the blanket analyzer severity, so the compiler-synthesized members of every shipped record (<Clone>$, copy ctor, Deconstruct, Equals, GetHashCode, ToString, PrintMembers, EqualityContract, ==/!=) have been shipping without an entry in PublicAPI.Shipped.txt. Harvested by raising RS0016 to warning on the project across every target framework and appended to Shipped — they are already public.\n\nThe <Clone>$ of every record that derives from an Abstractions record has a covariant return (the derived type) on net5.0+ but returns the base type on net462 / netstandard2.0, so those lines cannot live in the shared file. Adopts Try-Pattern's layout: PublicApi/modern and PublicApi/legacy PublicAPI.{Shipped,Unshipped}.txt, wired by IsTargetFrameworkCompatible(net5.0) in the csproj; the shared file keeps the TFM-invariant surface. On PublicApiAnalyzers 5.6.0 RS0017 accepts the <Clone>$ lines in the form RS0016 emits, so the blocker recorded in Chris-Wolfgang/Etl-Csv#263 no longer reproduces once the split is in place. Verified: RS0016 raised again reports nothing on any target; plain Release build has no RS0017.\n\nCo-Authored-By: Claude Opus 5 <noreply@anthropic.com>\n\n* chore: changelog fragment (internal) for the PublicAPI backfill\n\nCo-Authored-By: Claude Opus 5 <noreply@anthropic.com>\n\n---------\n\nCo-authored-by: Claude Opus 5 <noreply@anthropic.com>",
          "timestamp": "2026-09-17T20:11:37-04:00",
          "tree_id": "66e3fe7fe2b36f638cb7465dabd165a40abea256",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/a4486ad59dfc32891ce6c449c3e55b3bc77e2204"
        },
        "date": 1789690436984,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 79586.22998046875,
            "unit": "ns",
            "range": "± 679.371589721209"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 8092249.807291667,
            "unit": "ns",
            "range": "± 61829.837101929246"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.131091634432474,
            "unit": "ns",
            "range": "± 0.034662270074132695"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.668556809425354,
            "unit": "ns",
            "range": "± 0.008290694383371128"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 12.99340828259786,
            "unit": "ns",
            "range": "± 0.07410587898731273"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 18.623199899991352,
            "unit": "ns",
            "range": "± 0.3320526866948959"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.725768248240153,
            "unit": "ns",
            "range": "± 0.0043487995740440905"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 11509.110951741537,
            "unit": "ns",
            "range": "± 147.53228316450065"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "fa0cc52e6fbee326080c68639ddf3510bdc64937",
          "message": "build: adopt Wolfgang.Etl.Abstractions / TestKit / TestKit.Xunit 0.25.0 (#347)\n\nThe base contract classes now take the base configuration through CreateSut(int itemCount, int maximumItemCount, int skipItemCount, int reportingInterval); every implementer forwards the three values into its options record. Tests that configured a stage through the now-deprecated base setters configure through the record instead; the vestigial CreateSutWithTimer overrides go (Chris-Wolfgang/ETL-Abstractions#372 removes the member next).\n\nVerified locally: Release build 0 errors; unit suites green on net462 / netcoreapp3.1 / net10.0; coverage gate reproduced with no class below 90 %.\n\nCo-authored-by: Claude Opus 5 <noreply@anthropic.com>",
          "timestamp": "2026-09-18T21:02:02-04:00",
          "tree_id": "299f8841b083a7c335518ee14d60f658444cd153",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/fa0cc52e6fbee326080c68639ddf3510bdc64937"
        },
        "date": 1789779865378,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 60887.68395996094,
            "unit": "ns",
            "range": "± 263.5803858277718"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 5959576.997395833,
            "unit": "ns",
            "range": "± 6503.3361709679775"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 5.80574141194423,
            "unit": "ns",
            "range": "± 0.01400781131482673"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.5326073952019215,
            "unit": "ns",
            "range": "± 0.003457700950619659"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 10.81278249869744,
            "unit": "ns",
            "range": "± 0.1380197678484626"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 5.344950492183368,
            "unit": "ns",
            "range": "± 0.1384369605793452"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.5921498959263165,
            "unit": "ns",
            "range": "± 0.002091329827498266"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 9315.456756591797,
            "unit": "ns",
            "range": "± 13.778243384356728"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "b430fa51456d35b8d015d478f67b64af06dd2813",
          "message": "refactor: options constructor assigns backing fields, not the deprecated setters (#345) (#349)\n\nEvery `{ get; [Obsolete] set; }` property now has an explicit backing field the constructor / ApplyOptions writes, so the constructor no longer calls the setters it deprecates and the CS0618 pragma blocks that wrapped those writes are dropped (observation-only reads keep theirs). The `BatchSize` (≥ 1) and `BulkCopyTimeout` (≥ 0) guards now also run on the record's init accessors; the two record tests that expected the loader constructor to throw now assert the throw at `new SqlBulkCopyLoaderOptions { … }` and no longer need a SqlConnection.\n\nVerified locally: Release build 0 errors; unit suites green on net462 / net10.0; coverage gate reproduced with no class below 90 %.\n\nCo-authored-by: Claude Opus 5 <noreply@anthropic.com>",
          "timestamp": "2026-09-18T21:38:00-04:00",
          "tree_id": "b43cb1ac5ed4b9e57821bbc4f640229d598ac696",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/b430fa51456d35b8d015d478f67b64af06dd2813"
        },
        "date": 1789782025799,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 76466.13732910156,
            "unit": "ns",
            "range": "± 406.2276887069413"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7447001.143229167,
            "unit": "ns",
            "range": "± 62380.38375740086"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.150975639621416,
            "unit": "ns",
            "range": "± 0.012730844508055051"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6586986730496088,
            "unit": "ns",
            "range": "± 0.0028860176676147806"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.084822525580725,
            "unit": "ns",
            "range": "± 0.09012001213830266"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 16.318184693654377,
            "unit": "ns",
            "range": "± 0.07598657956329433"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.762296438217163,
            "unit": "ns",
            "range": "± 0.06733719266044522"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10539.03618367513,
            "unit": "ns",
            "range": "± 45.62369714392045"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "f36071bf3eaa807882e736d1e0caf9e2e3985886",
          "message": "docs(pack): add THIRD-PARTY-NOTICES.md and ship it in the package (#300) (#351)\n\nAdds the hand-maintained licence notices for the shipped runtime dependencies (Microsoft.Bcl.AsyncInterfaces, Microsoft.Data.SqlClient, Microsoft.Extensions.Logging.Abstractions, System.ComponentModel.Annotations — all MIT; the first-party source generator noted separately) in the Etl-Csv house format, and packs it unconditionally so a missing file fails `dotnet pack`.\n\nCo-authored-by: Claude Opus 5 <noreply@anthropic.com>",
          "timestamp": "2026-09-18T21:59:46-04:00",
          "tree_id": "cb51bd0164f0fffb9a9a78347f026d4e9aee2d8a",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/f36071bf3eaa807882e736d1e0caf9e2e3985886"
        },
        "date": 1789783328015,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 80094.2714029948,
            "unit": "ns",
            "range": "± 232.09818826429935"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7606064.6484375,
            "unit": "ns",
            "range": "± 2412.104164657834"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.135039508342743,
            "unit": "ns",
            "range": "± 0.02034683487698611"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6672258997956911,
            "unit": "ns",
            "range": "± 0.007632277625883673"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.430123627185822,
            "unit": "ns",
            "range": "± 0.044219828687331666"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 12.609529594580332,
            "unit": "ns",
            "range": "± 0.831542650171994"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.7282693212231,
            "unit": "ns",
            "range": "± 0.00402159166895972"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10773.122105916342,
            "unit": "ns",
            "range": "± 39.0861254986209"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "1db49d813bd7b7b212d0f8bfe65ea0c7abe66f6f",
          "message": "chore(analyzers): S1133 / S3427 off until the 2026-12-15 removal wave (dated src .editorconfig) (#365)\n\nResolves the 13 S1133 and 2 S3427 alerts with two dated, documented project-level exclusions.\n\nVerified locally: Release build 0 errors.\n\nCo-authored-by: Claude Opus 5 <noreply@anthropic.com>",
          "timestamp": "2026-09-19T14:31:43-04:00",
          "tree_id": "56c3cf65794bd4fdc7ea7b8aa44fc7c12986143d",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/1db49d813bd7b7b212d0f8bfe65ea0c7abe66f6f"
        },
        "date": 1789843020795,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 78513.54541015625,
            "unit": "ns",
            "range": "± 1086.7940458795706"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7699513.518229167,
            "unit": "ns",
            "range": "± 16806.035230956866"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.20932255188624,
            "unit": "ns",
            "range": "± 0.1637134880534965"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.660859743754069,
            "unit": "ns",
            "range": "± 0.0008678544188699842"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.247176696856817,
            "unit": "ns",
            "range": "± 0.04720895161200508"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 13.15973992149035,
            "unit": "ns",
            "range": "± 0.818294977513079"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.7386804024378457,
            "unit": "ns",
            "range": "± 0.026869842614846522"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 11001.034779866537,
            "unit": "ns",
            "range": "± 253.62830095231345"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "da1bf7858e3652ee6978b5dc03a0a30f20953ccf",
          "message": "fix(pack): ship the generated per-package THIRD-PARTY-NOTICES.md only (#375)\n\nrelease.yaml (previous PR) now renders obj/THIRD-PARTY-NOTICES.md per project\nand Directory.Build.props packs it at the package root; the csproj items that\npacked the repository-wide file to the same path made `dotnet pack` fail with\nNU5118 (warning-as-error, duplicate file) - the release would have died at the\npack step (ETL-Abstractions#633). The PR pipeline never packs, so this only\nshows at release time.\n\nCo-authored-by: Claude Opus 5 <noreply@anthropic.com>",
          "timestamp": "2026-09-21T14:23:21-04:00",
          "tree_id": "3ec44a6b9dadb14034c4a66b98188cce9fa2c5c9",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/da1bf7858e3652ee6978b5dc03a0a30f20953ccf"
        },
        "date": 1790015150655,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 81970.13155110677,
            "unit": "ns",
            "range": "± 136.0209371822347"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7704404.104166667,
            "unit": "ns",
            "range": "± 6931.924488241132"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.441085691253344,
            "unit": "ns",
            "range": "± 0.35981759674336994"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6819703876972198,
            "unit": "ns",
            "range": "± 0.03902821592306314"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.837305754423141,
            "unit": "ns",
            "range": "± 0.07853083172170308"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 15.047233402729034,
            "unit": "ns",
            "range": "± 1.3264519034955653"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.7326029116908708,
            "unit": "ns",
            "range": "± 0.007860129067356355"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 11495.511052449545,
            "unit": "ns",
            "range": "± 80.93989267095547"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "a0c75683588d422db8dc22b9fbe3fdd06f4c316a",
          "message": "build: adopt Wolfgang.Etl.Abstractions / ErrorPolicies / TestKit / TestKit.Xunit 0.26.0 (#379)\n\nDependency bump only: 0.26.0 declares IsTrimmable / IsAotCompatible on net8.0+\nand carries no public API change from 0.25.0, so no source changes are needed.\nRelease build and net10.0 test pass verified locally.\n\nCo-authored-by: Claude Opus 5 <noreply@anthropic.com>",
          "timestamp": "2026-09-22T09:38:46-04:00",
          "tree_id": "d9211cf49f1f9db5a6f8e36775157dca3e0b4fc6",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/a0c75683588d422db8dc22b9fbe3fdd06f4c316a"
        },
        "date": 1790084588855,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 78108.1016438802,
            "unit": "ns",
            "range": "± 694.6352298754352"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7603345.106770833,
            "unit": "ns",
            "range": "± 11257.930874324344"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 7.842570260167122,
            "unit": "ns",
            "range": "± 0.03808393509762522"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.830664778749148,
            "unit": "ns",
            "range": "± 0.20457105659020533"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.546438733736673,
            "unit": "ns",
            "range": "± 0.2919205599561375"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 7.944893956184387,
            "unit": "ns",
            "range": "± 0.1363030828527717"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.023703028758367,
            "unit": "ns",
            "range": "± 0.0018244492249574614"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 11700.277064005533,
            "unit": "ns",
            "range": "± 19.77686633136033"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "73e1637e0a295986c0787558318a97ee7b8b38e2",
          "message": "ci(semgrep): justify the two SQL-injection findings at source (#385)\n\nSqlConnectionCommandExecutor is the thin ISqlCommandExecutor behind\nSqlBulkCopyLoader's pre/post-load custom actions: the statement is the\ncaller's own, the same contract as Dapper's Execute or EF's ExecuteSqlRaw,\nand nothing in it mixes library data into the caller's string. The sample\nharness passes literal DDL/DML. Both sites carry `// nosemgrep` with that\nreasoning, so the finding stays visible in review instead of being dismissed\nin the Security tab where the next reader cannot see why.\n\nCo-authored-by: Claude Opus 5 <noreply@anthropic.com>",
          "timestamp": "2026-09-22T14:42:10-04:00",
          "tree_id": "e57c8795dabfae3a631cbe77aad89d865340ba05",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/73e1637e0a295986c0787558318a97ee7b8b38e2"
        },
        "date": 1790102723283,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 78926.3642578125,
            "unit": "ns",
            "range": "± 74.46955828912365"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7634269.40625,
            "unit": "ns",
            "range": "± 62746.470593521546"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 7.975023383895556,
            "unit": "ns",
            "range": "± 0.008152250710067546"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.8402055477102598,
            "unit": "ns",
            "range": "± 0.20121428226764254"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 14.097809761762619,
            "unit": "ns",
            "range": "± 0.43033277350034205"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 7.0874925802151365,
            "unit": "ns",
            "range": "± 0.5657493149972297"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.7056343406438828,
            "unit": "ns",
            "range": "± 0.0034140986659153797"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 11953.72226969401,
            "unit": "ns",
            "range": "± 34.04332988029026"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "91ab4a2a7c0291eebbc7e48e4e151af32199e178",
          "message": "docs(changelog): take the template's fragment README (repo-template#630) (#389)\n\nTwo additions: a label added after the fragment check ran does not reach a re-run (the re-run replays the original payload - push a commit instead), and the list of src/ files that never need a fragment (nested .editorconfig, globalconfig/ruleset/DotSettings, PublicAPI baselines) - the rule this repository's changelog.ps1 already implements.\n\nCo-authored-by: Claude Fable 5.1 <noreply@anthropic.com>",
          "timestamp": "2026-09-22T18:59:24-04:00",
          "tree_id": "66f67f7214023955e3ebfa7393666742aab78755",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/91ab4a2a7c0291eebbc7e48e4e151af32199e178"
        },
        "date": 1790118101537,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 76169.01118977864,
            "unit": "ns",
            "range": "± 719.967419702538"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7625362.856770833,
            "unit": "ns",
            "range": "± 38536.79989871597"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.213155140479406,
            "unit": "ns",
            "range": "± 0.20325873847204126"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6476195851961771,
            "unit": "ns",
            "range": "± 0.026300391067703915"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.413236876328787,
            "unit": "ns",
            "range": "± 0.15137448226715902"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 14.155012339353561,
            "unit": "ns",
            "range": "± 1.8075391198601993"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.6820343285799026,
            "unit": "ns",
            "range": "± 0.02417802649762669"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10512.28803507487,
            "unit": "ns",
            "range": "± 30.48519861096264"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "00279fe5a0fb06929ca0f88d41cf1049f98b8269",
          "message": "fix(semgrep): make the csharp-sqli waiver actually apply (#394)\n\n* fix(semgrep): make the csharp-sqli waiver actually apply\n\nThe `nosemgrep` marker on `SqlConnectionCommandExecutor.ExecuteNonQueryAsync`\nwas inert, so the SQL-injection finding kept reporting despite the waiver having\nbeen written months ago. Two independent reasons, both confirmed by running\nsemgrep 1.170.0 with `--config p/csharp` over the file:\n\n- The id was `csharp.lang.security.sqli.csharp-sqli`, one segment short of the\n  rule's actual id `csharp.lang.security.sqli.csharp-sqli.csharp-sqli`. A\n  `nosemgrep:` that names an id suppresses only an exact match; a near-miss is\n  silently ignored rather than reported as unknown.\n- The marker sat seven lines above the flagged statement, with the justification\n  comment in between. Semgrep honours the marker only on the finding's own line\n  or the line immediately before it.\n\nFixing either alone still leaves the finding reporting; the matrix was checked\nall four ways. The justification text now sits above the marker, so the marker\nkeeps its required adjacency, and a note records both constraints since getting\nthem wrong fails silently.\n\nNo behaviour change: comments only.\n\nCo-Authored-By: Claude Opus 5 <noreply@anthropic.com>\n\n* fix(semgrep): repair the same inert waiver in the samples harness\n\n`BulkLoadShadowWorkloads.ExecuteAsync` carried a `nosemgrep` marker with the same\ntwo faults as the one in src/: the short rule id, and the marker sitting above the\njustification rather than directly above the statement.\n\n`semgrep.yaml` scans only `src/`, so this one was not producing an alert. It is\nfixed anyway so a known-broken waiver is not left behind for whoever widens the\nscan scope. Verified: a scan over `src/ samples/` with the workflow's three\nconfigs reports 0 findings.\n\nCo-Authored-By: Claude Opus 5 <noreply@anthropic.com>\n\n---------\n\nCo-authored-by: Claude Opus 5 <noreply@anthropic.com>",
          "timestamp": "2026-09-23T08:16:15-04:00",
          "tree_id": "6b0900b7a4f4a1231940879f13ddf6745dce850c",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/00279fe5a0fb06929ca0f88d41cf1049f98b8269"
        },
        "date": 1790165925787,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 83958.77661132812,
            "unit": "ns",
            "range": "± 840.3224145155173"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7769380.020833333,
            "unit": "ns",
            "range": "± 68144.53900521297"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.457654863595963,
            "unit": "ns",
            "range": "± 0.0030209397489510182"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6935901020963987,
            "unit": "ns",
            "range": "± 0.05596622541947328"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.961353490749994,
            "unit": "ns",
            "range": "± 0.09311041383336947"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 18.354169925053913,
            "unit": "ns",
            "range": "± 0.7590903826090335"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.7259952699144683,
            "unit": "ns",
            "range": "± 0.0021665825532329384"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 11905.812642415365,
            "unit": "ns",
            "range": "± 95.90561669628882"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "4da9f6bec341c3b2f23dc4c678186cb1699fd82b",
          "message": "chore(pack): advance PackageValidation baseline to 0.9.0 (#395)\n\nv0.9.0 is published and indexed on the NuGet CDN, so the baseline can move off\n0.8.0 and the next release validates its API surface against what actually\nshipped. This was the one repo in the fleet whose post-release bump had been\nmissed — main was still on 0.8.0 with no PR open.\n\nVerified with a local `dotnet pack -c Release`: the 0.9.0 baseline resolves and\nPackageValidation passes, which is the NU1102 failure mode this bump has to be\ntimed around.\n\nCo-authored-by: Claude Opus 5 <noreply@anthropic.com>",
          "timestamp": "2026-09-23T09:18:35-04:00",
          "tree_id": "e6a2dd858ce5ae3e3a7629b2978d0c2a1b718ff5",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/4da9f6bec341c3b2f23dc4c678186cb1699fd82b"
        },
        "date": 1790169667241,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 77891.24287923177,
            "unit": "ns",
            "range": "± 202.53146784502195"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7563853.052083333,
            "unit": "ns",
            "range": "± 40313.74034849362"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.136257633566856,
            "unit": "ns",
            "range": "± 0.0250691568135857"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.678349956870079,
            "unit": "ns",
            "range": "± 0.022262951568258763"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 12.981427520513535,
            "unit": "ns",
            "range": "± 0.03714496491431143"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 13.683271944522858,
            "unit": "ns",
            "range": "± 0.2627683954162103"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.7213768611351647,
            "unit": "ns",
            "range": "± 0.0013689701949194536"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10800.714447021484,
            "unit": "ns",
            "range": "± 178.07234693958694"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "49699333+dependabot[bot]@users.noreply.github.com",
            "name": "dependabot[bot]",
            "username": "dependabot[bot]"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "c8c7066a9ed0d742aeff0c680e8c29af23ec908e",
          "message": "chore(deps): bump the github-actions group with 4 updates (#396)\n\nBumps the github-actions group with 4 updates: [github/codeql-action/upload-sarif](https://github.com/github/codeql-action), [benchmark-action/github-action-benchmark](https://github.com/benchmark-action/github-action-benchmark), [github/codeql-action/init](https://github.com/github/codeql-action) and [github/codeql-action/analyze](https://github.com/github/codeql-action).\n\n\nUpdates `github/codeql-action/upload-sarif` from 4.38.0 to 4.38.1\n- [Release notes](https://github.com/github/codeql-action/releases)\n- [Changelog](https://github.com/github/codeql-action/blob/main/CHANGELOG.md)\n- [Commits](https://github.com/github/codeql-action/compare/b96794f015dfd88f77b49b1c93e0fa7110f94c63...1c5b675653bb5c22dbe9b12b556ec555138e09fd)\n\nUpdates `benchmark-action/github-action-benchmark` from 1.22.1 to 1.22.2\n- [Release notes](https://github.com/benchmark-action/github-action-benchmark/releases)\n- [Changelog](https://github.com/benchmark-action/github-action-benchmark/blob/master/CHANGELOG.md)\n- [Commits](https://github.com/benchmark-action/github-action-benchmark/compare/v1.22.1...4322e5726e6334590d251fc4f92bec0efafc45dc)\n\nUpdates `github/codeql-action/init` from 4.38.0 to 4.38.1\n- [Release notes](https://github.com/github/codeql-action/releases)\n- [Changelog](https://github.com/github/codeql-action/blob/main/CHANGELOG.md)\n- [Commits](https://github.com/github/codeql-action/compare/b96794f015dfd88f77b49b1c93e0fa7110f94c63...1c5b675653bb5c22dbe9b12b556ec555138e09fd)\n\nUpdates `github/codeql-action/analyze` from 4.38.0 to 4.38.1\n- [Release notes](https://github.com/github/codeql-action/releases)\n- [Changelog](https://github.com/github/codeql-action/blob/main/CHANGELOG.md)\n- [Commits](https://github.com/github/codeql-action/compare/b96794f015dfd88f77b49b1c93e0fa7110f94c63...1c5b675653bb5c22dbe9b12b556ec555138e09fd)\n\n---\nupdated-dependencies:\n- dependency-name: github/codeql-action/upload-sarif\n  dependency-version: 4.38.1\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: github-actions\n- dependency-name: benchmark-action/github-action-benchmark\n  dependency-version: 1.22.2\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: github-actions\n- dependency-name: github/codeql-action/init\n  dependency-version: 4.38.1\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: github-actions\n- dependency-name: github/codeql-action/analyze\n  dependency-version: 4.38.1\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: github-actions\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>\nCo-authored-by: Chris Wolfgang <210299580+Chris-Wolfgang@users.noreply.github.com>",
          "timestamp": "2026-09-23T09:49:13-04:00",
          "tree_id": "cbf8c885c3b957e501f5b6c04d3bbf8d7b265a2f",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/c8c7066a9ed0d742aeff0c680e8c29af23ec908e"
        },
        "date": 1790171675875,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 60887.057189941406,
            "unit": "ns",
            "range": "± 43.55609849478932"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 5810985.739583333,
            "unit": "ns",
            "range": "± 10105.567404769858"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 6.074093267321587,
            "unit": "ns",
            "range": "± 0.009889170285209433"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6203949153423309,
            "unit": "ns",
            "range": "± 0.15843783935476013"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 11.43653185168902,
            "unit": "ns",
            "range": "± 0.03264956891275596"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 5.414505066970984,
            "unit": "ns",
            "range": "± 0.29235496106259895"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.5966183692216873,
            "unit": "ns",
            "range": "± 0.006867595721879558"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 9083.766932169596,
            "unit": "ns",
            "range": "± 44.915864866320945"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "49699333+dependabot[bot]@users.noreply.github.com",
            "name": "dependabot[bot]",
            "username": "dependabot[bot]"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "cd91466d98d3e1fa307fabc559e4111450a4a12d",
          "message": "Bump the dotnet-dependencies group with 11 updates (#397)\n\n* Bump the dotnet-dependencies group with 11 updates\n\nBumps CsCheck from 4.8.0 to 4.9.1\nBumps Meziantou.Analyzer from 3.0.167 to 3.0.283\nBumps Microsoft.Bcl.AsyncInterfaces from 10.0.11 to 10.0.12\nBumps Microsoft.Data.SqlClient from 7.0.2 to 7.1.0\nBumps Microsoft.Extensions.Logging.Abstractions from 10.0.11 to 10.0.12\nBumps Microsoft.SourceLink.GitHub from 10.0.400 to 10.0.401\nBumps nuget-license from 4.0.17 to 4.0.18\nBumps Roslynator.Analyzers from 4.16.1 to 5.0.0\nBumps SonarAnalyzer.CSharp from 10.32.0.713 to 10.34.0.3385\nBumps Testcontainers.MsSql from 4.14.0 to 4.15.0\nBumps Xunit.SkippableFact from 1.5.61 to 1.5.85\n\n---\nupdated-dependencies:\n- dependency-name: CsCheck\n  dependency-version: 4.9.1\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: Meziantou.Analyzer\n  dependency-version: 3.0.283\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: Microsoft.Bcl.AsyncInterfaces\n  dependency-version: 10.0.12\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: Microsoft.Data.SqlClient\n  dependency-version: 7.1.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: Microsoft.Extensions.Logging.Abstractions\n  dependency-version: 10.0.12\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: Microsoft.SourceLink.GitHub\n  dependency-version: 10.0.401\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: nuget-license\n  dependency-version: 4.0.18\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: Roslynator.Analyzers\n  dependency-version: 5.0.0\n  dependency-type: direct:production\n  update-type: version-update:semver-major\n  dependency-group: dotnet-dependencies\n- dependency-name: SonarAnalyzer.CSharp\n  dependency-version: 10.34.0.3385\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: Testcontainers.MsSql\n  dependency-version: 4.15.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: Testcontainers.MsSql\n  dependency-version: 4.15.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: Xunit.SkippableFact\n  dependency-version: 1.5.85\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: Xunit.SkippableFact\n  dependency-version: 1.5.85\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\n\n* build(deps): bring GcProfileWorkload in line with the group bump\n\nStage 1 fails restore on this PR:\n\n  error NU1605: Warning As Error: Detected package downgrade:\n  Microsoft.Data.SqlClient from 7.1.0 to 7.0.2\n\ntools/GcProfileWorkload is not in the PR's file list. The group bump raised\nMicrosoft.Data.SqlClient to 7.1.0 in src/, tests/ and samples/, but this project\nreferences the library by ProjectReference AND pins SqlClient 7.0.2 directly, so\nits direct reference is now lower than what it gets transitively. That is a\ndowngrade, TreatWarningsAsErrors makes NU1605 an error, and restore fails for the\nwhole build rather than just this project.\n\nThe same file also raised the SSH.NET advisories - NU1903 for\nGHSA-q939-rpr3-3284 and GHSA-mggc-4xg6-vcxf - because Testcontainers pulls\nSSH.NET 2025.1.0 transitively and this is the one project that never received\nthe forward pin its two siblings carry.\n\nSo: SqlClient to 7.1.0, Testcontainers.MsSql to 4.15.0 to match the rest of the\nrepository, and the SSH.NET 2026.0.0 security pin with the same rationale and the\nsame removal condition as Tests.Integration and ShadowWorkloads.\n\nVerified locally rather than by inference: restoring this project before the\nchange reproduces error NU1605 and NU1903 and exits 1; after it, restore is clean\nand exits 0.\n\nNote this commit ends Dependabot's management of this branch - it will not rebase\nor update the PR again, which is fine if it merges from here.\n\nCo-Authored-By: Claude Opus 5 <noreply@anthropic.com>\n\n* test: let the SqlConnection guard skip on PlatformNotSupportedException too\n\n*** TEST-CODE CHANGE - flagged for review per the house rule. ***\n\nWith restore fixed, Stage 1 got as far as running tests and 10 failed on the\nnet5.0 leg with:\n\n  System.PlatformNotSupportedException : Microsoft.Data.SqlClient is not\n  supported on this platform.\n    at Microsoft.Data.SqlClient.SqlConnection..ctor()\n\nBoth test classes already have a guard whose stated purpose is exactly this -\n\"the facts that need a real SqlConnection skip instead of fail there\" - but it\ncatches only TypeInitializationException, the SqlPerformanceCounters cctor\nfailure. Microsoft.Data.SqlClient ships lib/ assets for net462, net8.0, net9.0\nand netstandard2.0 only, so the net5.0-net7.0 legs bind netstandard2.0, whose\nmembers throw PlatformNotSupportedException outright. That escapes the catch,\npropagates out of the Lazy, and fails every test calling NewConnection().\n\nThe guard now treats it the same way, for the same reason: no real SqlConnection\nis available on that leg.\n\nThis is NOT caused by the version bump. 7.0.2 and 7.1.0 ship identical target\nframeworks - verified against both packages in the local NuGet cache - so the\nnet5.0 leg binds netstandard2.0 either way. The failures were latent and only\nbecame visible once the NU1605 downgrade stopped failing the build at restore.\n\nNo assertion is weakened and nothing is suppressed: on every leg where\nSqlClient works (net8.0/9.0/10.0, and the .NET Framework legs) these tests run\nexactly as before. Verified locally on net10.0: 338 passed, 0 skipped.\n\nWhat I could NOT verify locally: the skip itself. The PlatformNotSupportedException\nonly occurs on the Linux net5.0-net7.0 legs, and this machine is Windows, where\nSqlClient loads. CI is the real check.\n\nCo-Authored-By: Claude Opus 5 <noreply@anthropic.com>\n\n---------\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>\nCo-authored-by: Chris Wolfgang <210299580+Chris-Wolfgang@users.noreply.github.com>\nCo-authored-by: Claude Opus 5 <noreply@anthropic.com>",
          "timestamp": "2026-09-23T11:32:11-04:00",
          "tree_id": "72a5728435ce3d5c44405bce2b819c8e8d96be0d",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/cd91466d98d3e1fa307fabc559e4111450a4a12d"
        },
        "date": 1790177702509,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 84021.60518391927,
            "unit": "ns",
            "range": "± 138.47690190198776"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7581856.825520833,
            "unit": "ns",
            "range": "± 9264.767031355079"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 5.828696275750796,
            "unit": "ns",
            "range": "± 0.015391254946927776"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.7267665540178617,
            "unit": "ns",
            "range": "± 0.0145552772299511"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 12.044687151908875,
            "unit": "ns",
            "range": "± 0.055691885363228374"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 7.0717465082804365,
            "unit": "ns",
            "range": "± 0.0759854602313002"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.6290344471732776,
            "unit": "ns",
            "range": "± 0.0304457694863852"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10933.168228149414,
            "unit": "ns",
            "range": "± 69.06551366185344"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "7f595424432b65b963c96c4bc5ad1bf264d005c6",
          "message": "fix(generator): mark generated accessor types ExcludeFromCodeCoverage (#400)\n\nBulkCopyAccessorGenerator emits one BulkCopyAccessors_<mangled> class per\n[BulkCopyable] type. Those types carried no marker identifying them as generated,\nso coverage tools instrumented them like hand-written code.\n\nThat bites twice. Here, five generated classes reported 88% / 66% purely because\nsome tests map a fixture without reading every column, which broke the Stage 1\ngate on the v0.6.0 release PR. More importantly it bites consumers: our accessors\nare compiled into THEIR assembly, where they surface as partially-covered lines in\ncoverage they did not write and cannot test directly.\n\nExcludeFromCodeCoverage is the conventional marker for generator output and\ncoverlet honours it out of the box; it is already in this repo's ExcludeByAttribute\nlist. The generated code sits inside `#if NET5_0_OR_GREATER`, so TFM availability\nof the attribute is not a concern.\n\nThe accompanying test reflects over compiled metadata rather than generated text,\nwhich proves the attribute survived into the assembly. It counts the generated\ntypes it inspected and asserts that count is non-zero, so it cannot pass vacuously\nif the generator stops running.\n\nGeneratedCode was considered and deliberately left out: its version argument would\nchurn on every version bump for no coverage benefit.\n\nRemoving the now-redundant coverlet.runsettings exclusion is a follow-up, since\nthat file is protected and cannot share a PR with these changes.\n\nRefs #262\n\nCo-authored-by: Claude Opus 5 <noreply@anthropic.com>",
          "timestamp": "2026-09-24T09:37:37-04:00",
          "tree_id": "9d6802e132e8d08f7cd4ad114aa0ca4b59352e46",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/7f595424432b65b963c96c4bc5ad1bf264d005c6"
        },
        "date": 1790257228054,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 84447.25748697917,
            "unit": "ns",
            "range": "± 406.09309524019415"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7631187.536458333,
            "unit": "ns",
            "range": "± 15583.152690924118"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 6.3697086075941725,
            "unit": "ns",
            "range": "± 0.07282536014964064"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.8229002679387728,
            "unit": "ns",
            "range": "± 0.018948185010068352"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.048541128635406,
            "unit": "ns",
            "range": "± 0.08212985887063068"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 8.301847825447718,
            "unit": "ns",
            "range": "± 0.11596711444170082"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.2521676992376647,
            "unit": "ns",
            "range": "± 0.0676584563260926"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10801.64219156901,
            "unit": "ns",
            "range": "± 100.0920004532381"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "49699333+dependabot[bot]@users.noreply.github.com",
            "name": "dependabot[bot]",
            "username": "dependabot[bot]"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "05d260c67e09408ac2ac9adb313a2386c6e6d47f",
          "message": "Bump the dotnet-dependencies group with 8 updates (#461)\n\n* Bump the dotnet-dependencies group with 8 updates\n\nBumps coverlet.collector from 10.0.1 to 10.1.0\nBumps docfx from 2.80.1 to 2.81.0\nBumps jetbrains.resharper.globaltools from 2026.2.2 to 2026.2.3.1\nBumps Meziantou.Analyzer from 3.0.283 to 3.0.294\nBumps microsoft.cst.devskim.cli from 1.0.90 to 1.0.100\nBumps Microsoft.Data.SqlClient from 7.1.0 to 7.1.1\nBumps Roslynator.Analyzers from 5.0.0 to 5.0.1\nBumps SonarAnalyzer.CSharp from 10.34.0.3385 to 10.35.0.4138\n\n---\nupdated-dependencies:\n- dependency-name: coverlet.collector\n  dependency-version: 10.1.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: coverlet.collector\n  dependency-version: 10.1.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: docfx\n  dependency-version: 2.81.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: jetbrains.resharper.globaltools\n  dependency-version: 2026.2.3.1\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: Meziantou.Analyzer\n  dependency-version: 3.0.294\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: microsoft.cst.devskim.cli\n  dependency-version: 1.0.100\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: Microsoft.Data.SqlClient\n  dependency-version: 7.1.1\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: Roslynator.Analyzers\n  dependency-version: 5.0.1\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: SonarAnalyzer.CSharp\n  dependency-version: 10.35.0.4138\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\n\n* build(deps): bump Microsoft.Data.SqlClient to 7.1.1 in GcProfileWorkload\n\nDependabot bumped the library to 7.1.1 but not this tool project, which still\npinned 7.1.0, so restore failed with NU1605 (package downgrade).\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\n\n---------\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>\nCo-authored-by: Chris Wolfgang <210299580+Chris-Wolfgang@users.noreply.github.com>\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-10-11T09:44:42-04:00",
          "tree_id": "ba585a3ddccfcb379e616eea46734a6bb14a9841",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/05d260c67e09408ac2ac9adb313a2386c6e6d47f"
        },
        "date": 1791726867328,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 82303.28173828125,
            "unit": "ns",
            "range": "± 1312.5340687891128"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7702678.135416667,
            "unit": "ns",
            "range": "± 6350.968703684425"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.10641135275364,
            "unit": "ns",
            "range": "± 0.005044517894254344"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6651688565810522,
            "unit": "ns",
            "range": "± 0.0038647975885903177"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.881431847810745,
            "unit": "ns",
            "range": "± 0.171091056891579"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 16.003244310617447,
            "unit": "ns",
            "range": "± 2.4819602531722147"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.7218671391407647,
            "unit": "ns",
            "range": "± 0.0007127850751608549"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 11632.703521728516,
            "unit": "ns",
            "range": "± 113.76841430559972"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "0e3fd036ca27d9fa5b136b1f1cff4803b1ac1eca",
          "message": "fix(deps): pin System.Security.Cryptography.Pkcs 9.0.21 (CVE-2026-84008, CVE-2026-70162) (#480)\n\nMicrosoft.Data.SqlClient 7.1.1 brings in Pkcs 8.0.1 (9.0.18 on net10.0), now\nflagged by GHSA-846f-f764-76mx (high) and GHSA-2fmv-rv2c-59x7 (moderate).\nWith warnings as errors, restore fails NU1902/NU1903 on every branch, main\nincluded. A direct 9.0.21 reference is patched and satisfies SqlClient's\nranges on every TFM; a per-TFM 8.0.2 pin was a NU1605 downgrade for test\nprojects consuming the net8.0 asset from net9.0.\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-01T20:02:29-05:00",
          "tree_id": "c0aa83072f7f62ff69dfb87ab9104101cf6444d5",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/0e3fd036ca27d9fa5b136b1f1cff4803b1ac1eca"
        },
        "date": 1793582042257,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 67547.32588704427,
            "unit": "ns",
            "range": "± 245.15271066235513"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 6064676.497395833,
            "unit": "ns",
            "range": "± 5585.95988764271"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 5.6788260241349535,
            "unit": "ns",
            "range": "± 0.039156098647386235"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 1.0604559034109116,
            "unit": "ns",
            "range": "± 0.01653488526515935"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 10.517499253153801,
            "unit": "ns",
            "range": "± 0.01770294520431173"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 6.573796729246776,
            "unit": "ns",
            "range": "± 0.16977467348952055"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.7259795169035594,
            "unit": "ns",
            "range": "± 0.0005055841767561621"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 7970.540751139323,
            "unit": "ns",
            "range": "± 328.6649524911507"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "1566dff5c54edcf5f23b44f5de83c14c9396721b",
          "message": "chore(tests): modern-slot xunit runner, drop redundant NoWarn entries (#508)\n\n#488 project-file hygiene:\n- Concurrency, Fuzz, Snapshots (net10.0) and DocExamples (net8.0) move from\n  xunit.runner.visualstudio 2.8.2 capped `(,3.0.0)` to 3.0.1 uncapped - the\n  fleet's modern-slot rule, already followed by Tests.SourceLink. The cap\n  also stopped Dependabot from ever bumping them.\n- Their <NoWarn> lists drop MA0004, S1144, S6966, CA1707 and CA2007, which\n  the root .editorconfig already sets to none for tests/**/*.cs; CA1062 stays.\n- Tests.Unit: the two `</PackageReference>` closing tags were indented 8\n  spaces; now 4 like their siblings.\n\ncoverlet.collector is already 10.1.0 in every test project once the\ndependency stack below merges.\n\nRefs #488\n\nCo-authored-by: Claude Fable 5.1 <noreply@anthropic.com>",
          "timestamp": "2026-11-02T11:17:08-05:00",
          "tree_id": "02b342cb6b4086a41b8cc70a8db806db502a4b3c",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/1566dff5c54edcf5f23b44f5de83c14c9396721b"
        },
        "date": 1793639282843,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 46606.349548339844,
            "unit": "ns",
            "range": "± 575.6647035110486"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 4536677.065104167,
            "unit": "ns",
            "range": "± 106857.12979426686"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 4.069389313459396,
            "unit": "ns",
            "range": "± 0.07947792754209716"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.5004923728605112,
            "unit": "ns",
            "range": "± 0.022067870517624558"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 8.002686495582262,
            "unit": "ns",
            "range": "± 0.045550850796723004"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 4.503205992281437,
            "unit": "ns",
            "range": "± 0.24220526343747467"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 0.7418179611365,
            "unit": "ns",
            "range": "± 0.007806632176642146"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 7004.200922648112,
            "unit": "ns",
            "range": "± 21.704492844982894"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "b078fdfdc5dd227f4331bbb2256f19169e56e486",
          "message": "build(deps): re-apply the protected tool, analyzer and action pin bumps (#562)\n\nReportGenerator 5.5.12, Meziantou.Analyzer 3.0.317, Microsoft.SourceLink.GitHub\n10.0.403, actions/setup-python v7.1.0 and github/codeql-action v4.39.1, split out\nof the PR below so each PR changes only protected or only unprotected files.\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-02T20:46:45-05:00",
          "tree_id": "ee79bd6ad4462552e92687f8508d08084127a685",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/b078fdfdc5dd227f4331bbb2256f19169e56e486"
        },
        "date": 1793670560039,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 78999.14115397136,
            "unit": "ns",
            "range": "± 700.3740603014364"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7514437.471354167,
            "unit": "ns",
            "range": "± 3565.326502635331"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 9.173065150777498,
            "unit": "ns",
            "range": "± 0.3483532773193328"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6577230120698611,
            "unit": "ns",
            "range": "± 0.0014382553908813664"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.577172855536142,
            "unit": "ns",
            "range": "± 0.24638280723805"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 11.325486451387405,
            "unit": "ns",
            "range": "± 3.093391126161511"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.723935544490814,
            "unit": "ns",
            "range": "± 0.0022343398932664037"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10819.395167032877,
            "unit": "ns",
            "range": "± 221.52936816728857"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "49699333+dependabot[bot]@users.noreply.github.com",
            "name": "dependabot[bot]",
            "username": "dependabot[bot]"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "fdcd4c7f8d5bb75116b9fd90d4403e90cebe137c",
          "message": "Bump the dotnet-dependencies group with 4 updates (#573)\n\nBumps CsCheck from 5.0.0 to 5.0.1\nBumps jetbrains.resharper.globaltools from 2026.2.3.1 to 2026.2.4.1\nBumps Meziantou.Analyzer from 3.0.317 to 3.0.320\nBumps System.Security.Cryptography.Pkcs from 9.0.21 to 10.0.14\n\n---\nupdated-dependencies:\n- dependency-name: CsCheck\n  dependency-version: 5.0.1\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: jetbrains.resharper.globaltools\n  dependency-version: 2026.2.4.1\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: Meziantou.Analyzer\n  dependency-version: 3.0.320\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: System.Security.Cryptography.Pkcs\n  dependency-version: 10.0.14\n  dependency-type: direct:production\n  update-type: version-update:semver-major\n  dependency-group: dotnet-dependencies\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-04T15:40:38-05:00",
          "tree_id": "c7c549a1bac68730e63cc258ad9191b83b655d82",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/fdcd4c7f8d5bb75116b9fd90d4403e90cebe137c"
        },
        "date": 1793825383868,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 62749.35013834635,
            "unit": "ns",
            "range": "± 534.0903562416572"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 5947826.091145833,
            "unit": "ns",
            "range": "± 36501.92322284138"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 5.86381883919239,
            "unit": "ns",
            "range": "± 0.08226855145393744"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.2577386287351449,
            "unit": "ns",
            "range": "± 0.00038892169379873236"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 11.282850325107574,
            "unit": "ns",
            "range": "± 0.13342939899839776"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 5.737380124628544,
            "unit": "ns",
            "range": "± 0.1353794369376273"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.316773433238268,
            "unit": "ns",
            "range": "± 0.0013136884747537926"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 9170.252655029297,
            "unit": "ns",
            "range": "± 38.49072797012367"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "972b0b4a161fcff39d26f034e59dab5b68fe9cde",
          "message": "fix(trim): match the DbDataReader.GetFieldType return annotation (IL2093) (#575)\n\nTypeMapReader.GetFieldType overrides DbDataReader.GetFieldType, whose\nreturn value carries [DynamicallyAccessedMembers(PublicFields |\nPublicProperties)] on net5.0+. The override had no annotation, which\nInspectCode reports as IL2093 (code-scanning alert 1269). Add the same\nannotation under NET5_0_OR_GREATER.\n\nCo-authored-by: Claude Fable 5.1 <noreply@anthropic.com>",
          "timestamp": "2026-11-07T08:52:03-05:00",
          "tree_id": "8ae8b7a080676fc799bb2dab8203bdb15df9e5b4",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/972b0b4a161fcff39d26f034e59dab5b68fe9cde"
        },
        "date": 1794059692032,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 63905.61271158854,
            "unit": "ns",
            "range": "± 759.9301293513205"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 5941679.9609375,
            "unit": "ns",
            "range": "± 13095.126342380687"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 6.071856225530307,
            "unit": "ns",
            "range": "± 0.0023938519597204574"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.5375081015129884,
            "unit": "ns",
            "range": "± 0.01198568117030146"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 9.904019437730312,
            "unit": "ns",
            "range": "± 0.1719517089823212"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 4.95268368224303,
            "unit": "ns",
            "range": "± 0.13008603353798084"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.3843094805876415,
            "unit": "ns",
            "range": "± 0.004496284720404494"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 9159.822230021158,
            "unit": "ns",
            "range": "± 25.50954808655218"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "44848ac67e5ff2e420244c64840b82a18f66ff2c",
          "message": "fix(trim): justify the IL2026 suppression on the opt-in validation path (#576)\n\nValidateItem and ValidateNestedItem call DataAnnotations'\nValidationContext(object) and Validator.TryValidateObject, both\n[RequiresUnreferencedCode]. InspectCode reports six IL2026 alerts\n(1271-1276). Validation is opt-in (EnableDataValidation, off by\ndefault), so suppress with a justification on the two helpers and\ndocument the trimming requirement on EnableDataValidation.\n\nCo-authored-by: Claude Fable 5.1 <noreply@anthropic.com>",
          "timestamp": "2026-11-07T12:20:09-05:00",
          "tree_id": "c815b63cb571fb6c0ef3a9f82c09431785f6f84d",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/44848ac67e5ff2e420244c64840b82a18f66ff2c"
        },
        "date": 1794072159468,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 62931.10467529297,
            "unit": "ns",
            "range": "± 637.9185328133797"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 6178633.638020833,
            "unit": "ns",
            "range": "± 31159.39827164545"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 5.813269376754761,
            "unit": "ns",
            "range": "± 0.0037896440367445605"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.5308145682017008,
            "unit": "ns",
            "range": "± 0.0029050660242020154"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 11.180954391757647,
            "unit": "ns",
            "range": "± 0.5445842907649641"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 6.1492976148923235,
            "unit": "ns",
            "range": "± 0.08349340459758925"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.6084092160065968,
            "unit": "ns",
            "range": "± 0.0033161506473593566"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 9142.165130615234,
            "unit": "ns",
            "range": "± 88.19191419170477"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "4c634bdeda340ad779ffaa0d1f12c5530e143a5f",
          "message": "chore(semgrep): remove the inline nosemgrep markers (#502)\n\nWith the csharp-sqli rule excluded in semgrep.yaml (previous PR), the\ninline `// nosemgrep:` markers in SqlConnectionCommandExecutor and the\nShadowWorkloads sample harness are no longer needed. The rationale stays as a\nplain comment and points at the workflow, and the tool-version trivia about\nhow the marker had to be written is dropped.\n\nThe sample was never scanned (semgrep scans src/ only), so its marker was\ninert anyway.\n\nReplaces the pending nosemgrep-anchor-sqli changelog fragment, which\nadvertised the inline-marker approach, with one describing the config-level\nexclusion.\n\nRefs #486\n\nCo-authored-by: Claude Fable 5.1 <noreply@anthropic.com>",
          "timestamp": "2026-11-08T16:32:36-05:00",
          "tree_id": "4be287102d77f37e36bbb1b8e034741584abfab9",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/4c634bdeda340ad779ffaa0d1f12c5530e143a5f"
        },
        "date": 1794173929632,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 80054.34558105469,
            "unit": "ns",
            "range": "± 2350.0487669927434"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7502258.390625,
            "unit": "ns",
            "range": "± 85841.93503116406"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.141872773567835,
            "unit": "ns",
            "range": "± 0.01889617191969384"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.34939348697662354,
            "unit": "ns",
            "range": "± 0.0021423516317398963"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.38496900598208,
            "unit": "ns",
            "range": "± 0.4055775909156585"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 15.31400865316391,
            "unit": "ns",
            "range": "± 0.9596749464768398"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.7233657216032348,
            "unit": "ns",
            "range": "± 0.0032236033808296046"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10683.696212768555,
            "unit": "ns",
            "range": "± 53.80618944193857"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "49699333+dependabot[bot]@users.noreply.github.com",
            "name": "dependabot[bot]",
            "username": "dependabot[bot]"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "668c7e1b9ae204b807285940cc1563963d3828a2",
          "message": "build(deps): bump the github-actions group with 6 updates (#592)\n\nBumps the github-actions group with 6 updates:\n\n| Package | From | To |\n| --- | --- | --- |\n| [github/codeql-action/upload-sarif](https://github.com/github/codeql-action) | `4.39.1` | `4.39.3` |\n| [actions/setup-dotnet](https://github.com/actions/setup-dotnet) | `6.0.0` | `6.1.0` |\n| [github/codeql-action/init](https://github.com/github/codeql-action) | `4.39.1` | `4.39.3` |\n| [github/codeql-action/analyze](https://github.com/github/codeql-action) | `4.39.1` | `4.39.3` |\n| [actions/upload-artifact](https://github.com/actions/upload-artifact) | `7.0.1` | `7.0.2` |\n| [actions/download-artifact](https://github.com/actions/download-artifact) | `8.0.1` | `8.0.2` |\n\n\nUpdates `github/codeql-action/upload-sarif` from 4.39.1 to 4.39.3\n- [Release notes](https://github.com/github/codeql-action/releases)\n- [Changelog](https://github.com/github/codeql-action/blob/main/CHANGELOG.md)\n- [Commits](https://github.com/github/codeql-action/compare/9b3254085494b55a0f7c4c2b3d2d52cc712ce370...33d7b85da1a04171e211befe2c739303b9a4c066)\n\nUpdates `actions/setup-dotnet` from 6.0.0 to 6.1.0\n- [Release notes](https://github.com/actions/setup-dotnet/releases)\n- [Commits](https://github.com/actions/setup-dotnet/compare/a98b56852c35b8e3190ac28c8c2271da59106c68...0f4a354dd5547a28c70b7853dbd95d5b67886e73)\n\nUpdates `github/codeql-action/init` from 4.39.1 to 4.39.3\n- [Release notes](https://github.com/github/codeql-action/releases)\n- [Changelog](https://github.com/github/codeql-action/blob/main/CHANGELOG.md)\n- [Commits](https://github.com/github/codeql-action/compare/9b3254085494b55a0f7c4c2b3d2d52cc712ce370...33d7b85da1a04171e211befe2c739303b9a4c066)\n\nUpdates `github/codeql-action/analyze` from 4.39.1 to 4.39.3\n- [Release notes](https://github.com/github/codeql-action/releases)\n- [Changelog](https://github.com/github/codeql-action/blob/main/CHANGELOG.md)\n- [Commits](https://github.com/github/codeql-action/compare/9b3254085494b55a0f7c4c2b3d2d52cc712ce370...33d7b85da1a04171e211befe2c739303b9a4c066)\n\nUpdates `actions/upload-artifact` from 7.0.1 to 7.0.2\n- [Release notes](https://github.com/actions/upload-artifact/releases)\n- [Commits](https://github.com/actions/upload-artifact/compare/v7.0.1...cf430e030ddbb5b0abf93d22962f4752f3646cd9)\n\nUpdates `actions/download-artifact` from 8.0.1 to 8.0.2\n- [Release notes](https://github.com/actions/download-artifact/releases)\n- [Commits](https://github.com/actions/download-artifact/compare/v8.0.1...9000827ccba6bdab643e8b6fd33ac0654aef8333)\n\n---\nupdated-dependencies:\n- dependency-name: github/codeql-action/upload-sarif\n  dependency-version: 4.39.3\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: github-actions\n- dependency-name: actions/setup-dotnet\n  dependency-version: 6.1.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: github-actions\n- dependency-name: github/codeql-action/init\n  dependency-version: 4.39.3\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: github-actions\n- dependency-name: github/codeql-action/analyze\n  dependency-version: 4.39.3\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: github-actions\n- dependency-name: actions/upload-artifact\n  dependency-version: 7.0.2\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: github-actions\n- dependency-name: actions/download-artifact\n  dependency-version: 8.0.2\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: github-actions\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>",
          "timestamp": "2026-11-11T16:05:30-05:00",
          "tree_id": "ebff594ea5c18819b2344edf113d708ae9e99adf",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/668c7e1b9ae204b807285940cc1563963d3828a2"
        },
        "date": 1794431280045,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 59335.49814860026,
            "unit": "ns",
            "range": "± 170.3929062506997"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 5898468.346354167,
            "unit": "ns",
            "range": "± 20492.37531454382"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 6.162509123484294,
            "unit": "ns",
            "range": "± 0.044336753967629136"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.5289970065156618,
            "unit": "ns",
            "range": "± 0.002340204672368519"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 10.320210148890814,
            "unit": "ns",
            "range": "± 0.057906245515873214"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 5.500592055420081,
            "unit": "ns",
            "range": "± 0.24901162113871497"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.6554931898911793,
            "unit": "ns",
            "range": "± 0.030058908871393637"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 9462.02104695638,
            "unit": "ns",
            "range": "± 70.19288929886713"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "49699333+dependabot[bot]@users.noreply.github.com",
            "name": "dependabot[bot]",
            "username": "dependabot[bot]"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "69bd826243b1a2126e5fdab0065b9f71bfe3f9f4",
          "message": "Bump the dotnet-dependencies group with 9 updates (#593)\n\nBumps dotnet-reportgenerator-globaltool from 5.5.12 to 5.6.0\nBumps dotnet-stryker from 5.0.0 to 5.1.0\nBumps jetbrains.resharper.globaltools from 2026.2.4.1 to 2026.3.0\nBumps Meziantou.Analyzer from 3.0.320 to 3.0.324\nBumps Microsoft.Bcl.AsyncInterfaces from 10.0.14 to 11.0.0\nBumps Microsoft.Extensions.Logging.Abstractions from 10.0.14 to 11.0.0\nBumps Microsoft.SourceLink.GitHub from 10.0.403 to 11.0.100\nBumps SonarAnalyzer.CSharp from 10.35.0.4138 to 10.36.0.15337\nBumps System.Security.Cryptography.Pkcs from 10.0.14 to 11.0.0\n\n---\nupdated-dependencies:\n- dependency-name: dotnet-reportgenerator-globaltool\n  dependency-version: 5.6.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: dotnet-stryker\n  dependency-version: 5.1.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: jetbrains.resharper.globaltools\n  dependency-version: 2026.3.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: Meziantou.Analyzer\n  dependency-version: 3.0.324\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: Microsoft.Bcl.AsyncInterfaces\n  dependency-version: 11.0.0\n  dependency-type: direct:production\n  update-type: version-update:semver-major\n  dependency-group: dotnet-dependencies\n- dependency-name: Microsoft.Extensions.Logging.Abstractions\n  dependency-version: 11.0.0\n  dependency-type: direct:production\n  update-type: version-update:semver-major\n  dependency-group: dotnet-dependencies\n- dependency-name: Microsoft.SourceLink.GitHub\n  dependency-version: 11.0.100\n  dependency-type: direct:production\n  update-type: version-update:semver-major\n  dependency-group: dotnet-dependencies\n- dependency-name: SonarAnalyzer.CSharp\n  dependency-version: 10.36.0.15337\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: System.Security.Cryptography.Pkcs\n  dependency-version: 11.0.0\n  dependency-type: direct:production\n  update-type: version-update:semver-major\n  dependency-group: dotnet-dependencies\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>\nCo-authored-by: Chris Wolfgang <210299580+Chris-Wolfgang@users.noreply.github.com>",
          "timestamp": "2026-11-11T16:48:37-05:00",
          "tree_id": "cedcbc82da90199936ae154f672c7e419918eb5a",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/69bd826243b1a2126e5fdab0065b9f71bfe3f9f4"
        },
        "date": 1794433864859,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 61118.9365641276,
            "unit": "ns",
            "range": "± 585.1814873326529"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 5733274.158854167,
            "unit": "ns",
            "range": "± 114140.9060733653"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 4.830469494064649,
            "unit": "ns",
            "range": "± 0.029139887404805855"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 1.0338673268755276,
            "unit": "ns",
            "range": "± 0.026816502309499942"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 10.798028002182642,
            "unit": "ns",
            "range": "± 0.07304927780345781"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 7.313314378261566,
            "unit": "ns",
            "range": "± 0.08753277163450779"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.6859957079092662,
            "unit": "ns",
            "range": "± 0.07458777011332397"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 7506.664568583171,
            "unit": "ns",
            "range": "± 450.3975941524209"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "9b2b94ee1ba2746be6dcbcbefb3df061db9afb43",
          "message": "test: adopt DisposableStageContractTests for SqlBulkCopyLoader (#615)\n\nCo-authored-by: Claude Sonnet 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-17T16:37:19-05:00",
          "tree_id": "283aa53f269242321e28b0c598147b5e0bae5390",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/9b2b94ee1ba2746be6dcbcbefb3df061db9afb43"
        },
        "date": 1794952646431,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 83115.65612792969,
            "unit": "ns",
            "range": "± 206.10927217199864"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7753008.416666667,
            "unit": "ns",
            "range": "± 68118.95451570736"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.136540671189627,
            "unit": "ns",
            "range": "± 0.03341866064432063"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6838089923063914,
            "unit": "ns",
            "range": "± 0.032332084801497595"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 14.63524442911148,
            "unit": "ns",
            "range": "± 0.1164122907791789"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 12.214554781715075,
            "unit": "ns",
            "range": "± 2.63194642008244"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.737180821597576,
            "unit": "ns",
            "range": "± 0.03613612006711992"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 12023.706512451172,
            "unit": "ns",
            "range": "± 127.32050401119163"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "15209b1cfdbb9a3b20a2e79703ee87b446170cec",
          "message": "docs: list supported property types and state that others are skipped silently (#619)\n\nRefs #601\n\nCo-authored-by: Claude Sonnet 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-17T21:24:18-05:00",
          "tree_id": "6bfc6744ae99d1ea94236f3ff1a1017bbc605988",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/15209b1cfdbb9a3b20a2e79703ee87b446170cec"
        },
        "date": 1794968812196,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 81693.54390462239,
            "unit": "ns",
            "range": "± 486.8135089708519"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 8125481.052083333,
            "unit": "ns",
            "range": "± 243867.52635673503"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.207264537612597,
            "unit": "ns",
            "range": "± 0.09042581395538365"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6614129394292831,
            "unit": "ns",
            "range": "± 0.026898725986100012"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.543234060208002,
            "unit": "ns",
            "range": "± 0.05181069618638637"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 6.959439660112063,
            "unit": "ns",
            "range": "± 0.059877438148564915"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.738864933451017,
            "unit": "ns",
            "range": "± 0.02106478004568527"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 11229.08080037435,
            "unit": "ns",
            "range": "± 32.00010674411676"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "e124884b9f901464dbb380a38ed256f833d3dd88",
          "message": "test: adopt IdempotentLoaderContractTests for SqlBulkCopyLoader (#630)\n\nCo-authored-by: Claude Sonnet 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-20T14:14:34-05:00",
          "tree_id": "5db332ef619adfa4f1a882d1617364239fc0a628",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/e124884b9f901464dbb380a38ed256f833d3dd88"
        },
        "date": 1795202267304,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 60609.061950683594,
            "unit": "ns",
            "range": "± 782.13436613532"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 5738465.2109375,
            "unit": "ns",
            "range": "± 35619.991792318695"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 5.570510998368263,
            "unit": "ns",
            "range": "± 0.00279223281656109"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.5971323599418005,
            "unit": "ns",
            "range": "± 0.010349066732178442"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 11.389113237460455,
            "unit": "ns",
            "range": "± 0.3788042259814171"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 5.29379740357399,
            "unit": "ns",
            "range": "± 0.04779235626527863"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.269685834646225,
            "unit": "ns",
            "range": "± 0.12529695645702646"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 7475.097829182942,
            "unit": "ns",
            "range": "± 6.728754180919127"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "49699333+dependabot[bot]@users.noreply.github.com",
            "name": "dependabot[bot]",
            "username": "dependabot[bot]"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "d5f7f21ea8d9868d5599892d7f986f1df4074d42",
          "message": "Bump coverlet.collector and 6 others (#628)\n\n* Bump coverlet.collector and 6 others\n\nBumps coverlet.collector from 10.1.0 to 10.1.1\nBumps Meziantou.Analyzer from 3.0.324 to 3.0.341\nBumps microsoft.cst.devskim.cli from 1.0.100 to 1.0.103\nBumps Microsoft.Data.SqlClient from 7.1.1 to 7.1.2\nBumps nuget-license from 4.0.18 to 4.0.19\nBumps SSH.NET from 2026.0.0 to 2026.0.1\nBumps Testcontainers.MsSql from 4.16.0 to 4.17.0\n\n---\nupdated-dependencies:\n- dependency-name: coverlet.collector\n  dependency-version: 10.1.1\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: coverlet.collector\n  dependency-version: 10.1.1\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: coverlet.collector\n  dependency-version: 10.1.1\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: coverlet.collector\n  dependency-version: 10.1.1\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: coverlet.collector\n  dependency-version: 10.1.1\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: coverlet.collector\n  dependency-version: 10.1.1\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: coverlet.collector\n  dependency-version: 10.1.1\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: Meziantou.Analyzer\n  dependency-version: 3.0.341\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: microsoft.cst.devskim.cli\n  dependency-version: 1.0.103\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: Microsoft.Data.SqlClient\n  dependency-version: 7.1.2\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: nuget-license\n  dependency-version: 4.0.19\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: SSH.NET\n  dependency-version: 2026.0.1\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: SSH.NET\n  dependency-version: 2026.0.1\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: Testcontainers.MsSql\n  dependency-version: 4.17.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: Testcontainers.MsSql\n  dependency-version: 4.17.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\n\n* build(deps): bump the GcProfileWorkload pins to match the rest of the group (NU1605)\n\nCo-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>\n\n---------\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>\nCo-authored-by: Chris Wolfgang <210299580+Chris-Wolfgang@users.noreply.github.com>\nCo-authored-by: Claude Sonnet 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-20T19:26:58-05:00",
          "tree_id": "b34b4ee8a6b8868a490e7c4d238803a04f663942",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/d5f7f21ea8d9868d5599892d7f986f1df4074d42"
        },
        "date": 1795221336291,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 80676.34521484375,
            "unit": "ns",
            "range": "± 590.6684114517321"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7581930.768229167,
            "unit": "ns",
            "range": "± 27968.986314029087"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.167987182736397,
            "unit": "ns",
            "range": "± 0.055813027318977755"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6947642912467321,
            "unit": "ns",
            "range": "± 0.04609814653577814"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.440900603930155,
            "unit": "ns",
            "range": "± 0.09241237476367756"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 16.790149807929993,
            "unit": "ns",
            "range": "± 0.4167371857411953"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.7256239354610443,
            "unit": "ns",
            "range": "± 0.006541734616779979"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 11359.75033569336,
            "unit": "ns",
            "range": "± 113.5131951503592"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "c4f4eb3df03da6fd20bff3005c805758b0339990",
          "message": "docs: cite ETL-Abstractions ADR-0015 for the AssemblyVersion policy (#636)\n\nThe csproj comment and ADR-0007 cited \"ADR-0011 in ETL-Abstractions\", which\nis the test-doubles packaging decision. The family AssemblyVersion policy is\nrecorded as ADR-0015 (ETL-Abstractions#989, merged 2026-11-18).\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-21T14:25:26-05:00",
          "tree_id": "390f77c881b8466f5ada32107f3d046e4d150eb9",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/c4f4eb3df03da6fd20bff3005c805758b0339990"
        },
        "date": 1795289495860,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 80762.2587076823,
            "unit": "ns",
            "range": "± 2736.982380210977"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7605234.78125,
            "unit": "ns",
            "range": "± 11973.573402088357"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.926212216416994,
            "unit": "ns",
            "range": "± 0.6239746722096516"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6572946111361185,
            "unit": "ns",
            "range": "± 0.0018847770553352917"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.39168494939804,
            "unit": "ns",
            "range": "± 0.10434145044776721"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 17.687131732702255,
            "unit": "ns",
            "range": "± 0.8022799699358989"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.7658043230573335,
            "unit": "ns",
            "range": "± 0.04128200382065397"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 11172.59823099772,
            "unit": "ns",
            "range": "± 41.83832363287713"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "3343d1dbef831f9f329952dd361fce67d61dd2aa",
          "message": "Release v0.10.0 — SqlBulkCopyLoader pipeline sink, loader/generator fixes (#651)\n\n* release: v0.10.0\n\nMINOR bump from 0.9.0: new SqlBulkCopyLoader pipeline sink terminator (#509); loader/generator fixes; Abstractions 0.28.0. Folds PublicAPI.Unshipped into Shipped and assembles 18 changelog fragments. PackageValidationBaselineVersion left at 0.9.0 (post-deploy follow-up).\n\nCo-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>\n\n* ci: re-fire checks with no-changelog label\n\nCo-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>\n\n---------\n\nCo-authored-by: Claude Sonnet 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-23T18:25:24-05:00",
          "tree_id": "31053c6d995071c9c4d5c5421e351db2b2179843",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/3343d1dbef831f9f329952dd361fce67d61dd2aa"
        },
        "date": 1795477102835,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 61178.26527913412,
            "unit": "ns",
            "range": "± 305.37319108683977"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 5890777.0703125,
            "unit": "ns",
            "range": "± 8277.797107271821"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 6.504283343752225,
            "unit": "ns",
            "range": "± 0.01827021866098962"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.2573285810649395,
            "unit": "ns",
            "range": "± 0.0012395201580001978"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 10.617526729901632,
            "unit": "ns",
            "range": "± 0.15754182557576776"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 5.770795956254005,
            "unit": "ns",
            "range": "± 0.1871683194943144"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.6618084634343784,
            "unit": "ns",
            "range": "± 0.0014539551132930401"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 9072.44140625,
            "unit": "ns",
            "range": "± 19.90403200827482"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "84ac3f4fee593fc0336e354d0c839a24e4236b53",
          "message": "chore(pack): advance PackageValidation baseline to 0.10.0 (#654)\n\nv0.10.0 is published and indexed on the NuGet CDN, so the baseline can move off 0.9.0 and the next release validates its API surface against what actually shipped. PublicAPI.Unshipped.txt is already empty (folded in the release PR).\n\nCo-authored-by: Claude Sonnet 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-24T12:26:08-05:00",
          "tree_id": "6adc74b403c6ee41dc73cd01ffc823e04b65c8a9",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/84ac3f4fee593fc0336e354d0c839a24e4236b53"
        },
        "date": 1795541360203,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 78257.24173990886,
            "unit": "ns",
            "range": "± 959.2712488662346"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7642435.1328125,
            "unit": "ns",
            "range": "± 79548.6723972483"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.15853537619114,
            "unit": "ns",
            "range": "± 0.031784982875041716"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6598271454373995,
            "unit": "ns",
            "range": "± 0.0022802655153832613"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.072688043117523,
            "unit": "ns",
            "range": "± 0.12167298409100169"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 15.468162467082342,
            "unit": "ns",
            "range": "± 0.7081842525482881"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.729314332207044,
            "unit": "ns",
            "range": "± 0.034038336583921074"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10839.821528116861,
            "unit": "ns",
            "range": "± 82.81343389437508"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "f70f86bef3fd906dc35e3c885f8cd372b0b9a713",
          "message": "feat: warn when properties are skipped for an unsupported type (#601) (#657)\n\n* feat: warn when properties are skipped for an unsupported type (#601)\n\nTypeMap now records the public readable, non-[NotMapped] properties that map\nto neither a column nor a nested table, on the reflection path and (through a\nnew GeneratedTypeDescriptor.SkippedPropertyNames) on the [BulkCopyable] path.\nSqlBulkCopyLoader logs one warning (event id 107) per record type in the map\ngraph naming them. Behaviour is otherwise unchanged; the load still succeeds.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\n\n* test: make SkippedPropertyTests' System.Linq using conditional like its use\n\nInspectCode flagged it as redundant (code-scanning #1298): the only Linq call\nsits under NET5_0_OR_GREATER.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\n\n---------\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-27T20:15:27-05:00",
          "tree_id": "134f8c8b0031aee6eb12ba551275bc1268d4e85d",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/f70f86bef3fd906dc35e3c885f8cd372b0b9a713"
        },
        "date": 1795828772898,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 61352.68123372396,
            "unit": "ns",
            "range": "± 311.79419605906907"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 6009934.830729167,
            "unit": "ns",
            "range": "± 30308.540153107748"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 6.290373946229617,
            "unit": "ns",
            "range": "± 0.048621038639795534"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.5262851044535637,
            "unit": "ns",
            "range": "± 0.0029346278431035566"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 11.581958666443825,
            "unit": "ns",
            "range": "± 0.0938563515412109"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 5.473284348845482,
            "unit": "ns",
            "range": "± 0.0159239079614398"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.3660105541348457,
            "unit": "ns",
            "range": "± 0.03569036005333305"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 9053.468149820963,
            "unit": "ns",
            "range": "± 31.449605422373875"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "c01ba8a27b92895ba17cb6b3f592acb3240f43ee",
          "message": "feat: target net11.0 (#678)\n\nAdds net11.0 to the library and the unit test project (TargetFrameworks stays\non one line), moves global.json to the 11.0.100 SDK, adds a changelog\nfragment and updates the TFM/SDK mentions in README, CONTRIBUTING and the\ndocfx getting-started page.\n\nCloses #590\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-29T22:41:55-05:00",
          "tree_id": "421cb31944bfdd450f0b4ef4fe1b21dfdbdef9a4",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/c01ba8a27b92895ba17cb6b3f592acb3240f43ee"
        },
        "date": 1796010339548,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 76850.1982421875,
            "unit": "ns",
            "range": "± 124.48367673104205"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7737635.651041667,
            "unit": "ns",
            "range": "± 41603.84322901208"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.166710252563158,
            "unit": "ns",
            "range": "± 0.061928754521384244"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6645413537820181,
            "unit": "ns",
            "range": "± 0.0025598359778615304"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 12.924272775650024,
            "unit": "ns",
            "range": "± 0.20575018884517304"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 16.288608531157177,
            "unit": "ns",
            "range": "± 1.28086677296208"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.7706478014588356,
            "unit": "ns",
            "range": "± 0.04625077597337571"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10656.935216267904,
            "unit": "ns",
            "range": "± 210.40068041993374"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "8219412940dafd1dfc11e5325c20b0b031c028eb",
          "message": "test: kill or annotate the remaining #414 mutation survivors (#693)\n\n* test: mark the equivalent #414 survivors and pin the SqlBulkCopyOptions hand-off\n\nAnnotate the 13 mutants that no unit test can observe with\n'// Stryker disable once <mutator> : <reason>' (ColumnMap.cs:158's dead else\nbranch is removed instead), and add internal accessors so unit tests can see the\nSqlBulkCopyOptions the public constructors pass to the wrapper factory, which\nkills SqlBulkCopyLoader.cs:121 and :212.\n\nRefs #414\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\n\n* test: widen the EtlPipeline and TypeMap.Create annotations to their block mutants\n\nDisabling only the statement mutant exposed the block-removal mutant of the same\nguard / finally block, which is equivalent for the same reason.\n\nRefs #414\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\n\n---------\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-05T16:24:37-05:00",
          "tree_id": "30e0183c701fcb38c0c93d53fe074aaa9627629c",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/8219412940dafd1dfc11e5325c20b0b031c028eb"
        },
        "date": 1796506034345,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 61486.79597981771,
            "unit": "ns",
            "range": "± 192.97521125680265"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 6208015.815104167,
            "unit": "ns",
            "range": "± 30707.01551276503"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 6.051321022212505,
            "unit": "ns",
            "range": "± 0.07105788613064493"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.5479726642370224,
            "unit": "ns",
            "range": "± 0.015374558436633858"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 10.219195653994879,
            "unit": "ns",
            "range": "± 0.04311825953560714"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 5.787443712353706,
            "unit": "ns",
            "range": "± 0.12517756080628825"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.4144440988699596,
            "unit": "ns",
            "range": "± 0.034505571471106715"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 9111.23817952474,
            "unit": "ns",
            "range": "± 24.026850210595878"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "0392b9ae7944dab40e9226e2a01643f3f81d9c97",
          "message": "Release v0.11.0 — net11.0 target, warning for skipped properties (#699)\n\n* release: v0.11.0\n\nMINOR bump per the 0.x release policy: adds the net11.0 target (#678) and\na warning when properties are skipped for an unsupported type (#601),\nwhich adds GeneratedTypeDescriptor.SkippedPropertyNames and a constructor\noverload. Folds the PublicAPI.Unshipped entries into Shipped and assembles\nthe changelog fragments into CHANGELOG.md.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\n\n* ci: re-run checks with the no-changelog label\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\n\n---------\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-07T12:57:43-05:00",
          "tree_id": "4ad0c5be9a2ff5fc1ebf95a9882771e3390a1fb0",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/0392b9ae7944dab40e9226e2a01643f3f81d9c97"
        },
        "date": 1796666657770,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 81738.77681477864,
            "unit": "ns",
            "range": "± 676.6333834258352"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7568210.309895833,
            "unit": "ns",
            "range": "± 10497.084773525175"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.238109310468039,
            "unit": "ns",
            "range": "± 0.17962974347387273"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.682588592171669,
            "unit": "ns",
            "range": "± 0.038044237147464396"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.809720307588577,
            "unit": "ns",
            "range": "± 0.17582318301523941"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 17.174270351727802,
            "unit": "ns",
            "range": "± 0.4211541042098119"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.77395136654377,
            "unit": "ns",
            "range": "± 0.055721473513977576"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10991.648228963217,
            "unit": "ns",
            "range": "± 219.8922361084182"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "ff75feece3caf18c90a09755c4def131928da6fd",
          "message": "chore: update Etl.Abstractions/TestKit to 0.29.0 (#700)\n\nMoves every Wolfgang.Etl.Abstractions / ErrorPolicies / TestKit / TestKit.Xunit\nreference from 0.28.0 to 0.29.0 (published 2026-12-07), ahead of the next\nrelease, so Dependabot has nothing to bump. No source or test changes needed.\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-07T17:44:24-05:00",
          "tree_id": "2df83cc78f16759da4720a44119110a0f35cd2ab",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/ff75feece3caf18c90a09755c4def131928da6fd"
        },
        "date": 1796683796790,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 81322.61844889323,
            "unit": "ns",
            "range": "± 861.2188298648248"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7633192.953125,
            "unit": "ns",
            "range": "± 12151.634080730468"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.275967131058374,
            "unit": "ns",
            "range": "± 0.11042377584618782"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6697235281268755,
            "unit": "ns",
            "range": "± 0.016883769961664054"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.371337016423544,
            "unit": "ns",
            "range": "± 0.07358779847548272"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 16.853783696889877,
            "unit": "ns",
            "range": "± 0.42225047366835994"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.74513058612744,
            "unit": "ns",
            "range": "± 0.020348849994810812"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 11186.567794799805,
            "unit": "ns",
            "range": "± 159.18299070162422"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "f183a1bf5e40b3abc7a6be6a3305e5af1ab8511d",
          "message": "chore(pack): advance PackageValidation baseline to 0.11.0 (#702)\n\nThe release is on nuget.org, so the next release validates its API surface\nagainst what actually shipped.\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-08T08:33:35-05:00",
          "tree_id": "96b4f96a044fa6344c1832f630c9ce9b75dfb066",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/f183a1bf5e40b3abc7a6be6a3305e5af1ab8511d"
        },
        "date": 1796736967645,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 44216.34334309896,
            "unit": "ns",
            "range": "± 1343.9982829781766"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 4158628.3541666665,
            "unit": "ns",
            "range": "± 46096.15091146835"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 4.2859753121932345,
            "unit": "ns",
            "range": "± 0.05595828902248908"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.4656031255920728,
            "unit": "ns",
            "range": "± 0.016801594063383055"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 8.158963918685913,
            "unit": "ns",
            "range": "± 0.10010659936659566"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 4.137072674930096,
            "unit": "ns",
            "range": "± 0.2944376693390536"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 0.8166965469717979,
            "unit": "ns",
            "range": "± 0.2074843275840006"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 6981.4813893636065,
            "unit": "ns",
            "range": "± 231.2762518594738"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "a8d9f42364ffea159504e6f6bd6ff7daa07696db",
          "message": "fix(loader): warn when a mapped type has no columns, only nested tables (#735) (#738)\n\n* fix(loader): warn when a mapped type has no columns, only nested tables (#735)\n\nA type that is not [NotMapped] but has no column properties and at least one\nnested table passed TypeMap validation and was bulk-copied with zero column\nmappings. The loader now logs a warning (event 108) for such a type, as #601\ndid for skipped properties; it becomes an error in the next breaking release.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\n\n* docs: describe the event 108 warning for columnless mapped types (#735)\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\n\n---------\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-08T20:37:19-05:00",
          "tree_id": "7c8ba6262528a029f7ab151ed7e81ece31e232a9",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/a8d9f42364ffea159504e6f6bd6ff7daa07696db"
        },
        "date": 1796780397445,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 79473.41951497395,
            "unit": "ns",
            "range": "± 1853.4770730543773"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7458591.6640625,
            "unit": "ns",
            "range": "± 32923.43404148919"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.100693677862486,
            "unit": "ns",
            "range": "± 0.0035486742029769603"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.7132550353805224,
            "unit": "ns",
            "range": "± 0.021449080578881112"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 12.979803999265036,
            "unit": "ns",
            "range": "± 0.09120062796464048"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 16.9085975587368,
            "unit": "ns",
            "range": "± 0.15054432534584325"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.752326255043348,
            "unit": "ns",
            "range": "± 0.05107787106083348"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10716.498051961264,
            "unit": "ns",
            "range": "± 155.73338759335738"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "4adee3a66d6f858969b9da2128262aa0caa68c3b",
          "message": "docs: fix the attestation command, docs-deploy trigger and Quick Start order (#723) (#749)\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-09T12:37:56-05:00",
          "tree_id": "ac140a8311b6787a64034e377457e27c3c34d329",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/4adee3a66d6f858969b9da2128262aa0caa68c3b"
        },
        "date": 1796838055783,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 82661.99780273438,
            "unit": "ns",
            "range": "± 832.7922601209365"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7597272.286458333,
            "unit": "ns",
            "range": "± 18783.725906514144"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.148738841215769,
            "unit": "ns",
            "range": "± 0.013148053443622585"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.7085117821892103,
            "unit": "ns",
            "range": "± 0.04106733016333869"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.703617950280508,
            "unit": "ns",
            "range": "± 0.35060549150435993"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 15.690657575925192,
            "unit": "ns",
            "range": "± 0.10867524903398079"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.7008527417977652,
            "unit": "ns",
            "range": "± 0.006662998711625998"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 11328.744700113932,
            "unit": "ns",
            "range": "± 64.04559428354722"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "eb37b36074eeffaf6e38b5fcc4adedffe5e55b7d",
          "message": "ci: put docfx, build-all-versions and stryker's main runs in the gh-pages concurrency group (#709) (#760)\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-09T16:31:18-05:00",
          "tree_id": "9541cdc7d4c20dda600ae3bbc98f4841d7147779",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/eb37b36074eeffaf6e38b5fcc4adedffe5e55b7d"
        },
        "date": 1796852072672,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 48906.12430826823,
            "unit": "ns",
            "range": "± 412.05867198885204"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 4514669.2265625,
            "unit": "ns",
            "range": "± 13472.007584547051"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 4.410283423960209,
            "unit": "ns",
            "range": "± 0.14269733227541162"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.44085803876320523,
            "unit": "ns",
            "range": "± 0.10352239305711385"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 8.884279509385427,
            "unit": "ns",
            "range": "± 0.26725651517281784"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 4.46605400244395,
            "unit": "ns",
            "range": "± 0.08910150581892765"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 0.9175250244637331,
            "unit": "ns",
            "range": "± 0.0763130403019724"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 7759.870712280273,
            "unit": "ns",
            "range": "± 157.1438714583534"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "e28aee927ab979f0c1a555f438ed8374935a14dc",
          "message": "fix(deps): pin System.Text.Json and Microsoft.Bcl.Cryptography to 11.0.1 (GHSA-jhxf-6qff-p2jg) (#796)\n\nMicrosoft.Data.SqlClient 7.1.2 resolves System.Text.Json 10.0.3 below net8.0\nand Microsoft.Bcl.Cryptography 11.0.0 below net10.0, both affected by\nCVE-2026-128145. NuGet audit fails restore (NU1903 as error), so every PR's\nAOT smoke and reproducible-build jobs fail. Both are pinned to the patched\n11.0.1 where those versions resolve; System.Text.Json 11.0.1 needs\nMicrosoft.Bcl.AsyncInterfaces 11.0.1, so that direct reference moves from\n11.0.0 (otherwise NU1605).\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-10T09:11:33-05:00",
          "tree_id": "75fd73bdfab710e51a146eb7356fac76af08c179",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/e28aee927ab979f0c1a555f438ed8374935a14dc"
        },
        "date": 1796912077832,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 95835.13358561198,
            "unit": "ns",
            "range": "± 1134.021583293904"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7255416.260416667,
            "unit": "ns",
            "range": "± 6657.249740160315"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 6.044632787505786,
            "unit": "ns",
            "range": "± 0.021799374934940115"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.7275256514549255,
            "unit": "ns",
            "range": "± 0.01081591772919226"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.888012796640396,
            "unit": "ns",
            "range": "± 0.27455916365747274"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 9.03223509589831,
            "unit": "ns",
            "range": "± 0.14678238519099482"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.5124428148070972,
            "unit": "ns",
            "range": "± 0.027992390010172813"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 11463.118392944336,
            "unit": "ns",
            "range": "± 41.208883468648104"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "49699333+dependabot[bot]@users.noreply.github.com",
            "name": "dependabot[bot]",
            "username": "dependabot[bot]"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "2072f50c580fb408dc1816924037dbfbadea3448",
          "message": "Bump the dotnet-dependencies group with 7 updates (#790)\n\nBumps jetbrains.resharper.globaltools from 2026.3.0.2 to 2026.3.1\nBumps Meziantou.Analyzer from 3.0.344 to 3.0.347\nBumps Microsoft.Bcl.AsyncInterfaces from 11.0.0 to 11.0.1\nBumps Microsoft.Extensions.Logging.Abstractions from 11.0.0 to 11.0.1\nBumps Microsoft.NET.Test.Sdk from 18.12.0 to 18.13.0\nBumps Microsoft.VisualStudio.Threading.Analyzers from 18.12.1 to 18.13.4\nBumps System.Security.Cryptography.Pkcs from 11.0.0 to 11.0.1\n\n---\nupdated-dependencies:\n- dependency-name: jetbrains.resharper.globaltools\n  dependency-version: 2026.3.1\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: Meziantou.Analyzer\n  dependency-version: 3.0.347\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: Microsoft.Bcl.AsyncInterfaces\n  dependency-version: 11.0.1\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: Microsoft.Extensions.Logging.Abstractions\n  dependency-version: 11.0.1\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: Microsoft.NET.Test.Sdk\n  dependency-version: 18.13.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: Microsoft.NET.Test.Sdk\n  dependency-version: 18.13.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: Microsoft.NET.Test.Sdk\n  dependency-version: 18.13.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: Microsoft.NET.Test.Sdk\n  dependency-version: 18.13.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: Microsoft.NET.Test.Sdk\n  dependency-version: 18.13.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: Microsoft.NET.Test.Sdk\n  dependency-version: 18.13.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: Microsoft.VisualStudio.Threading.Analyzers\n  dependency-version: 18.13.4\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: System.Security.Cryptography.Pkcs\n  dependency-version: 11.0.1\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>\nCo-authored-by: Chris Wolfgang <210299580+Chris-Wolfgang@users.noreply.github.com>",
          "timestamp": "2026-12-10T10:15:24-05:00",
          "tree_id": "fd6c7e656e7b356ac236646956b41d83f5d73a22",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/2072f50c580fb408dc1816924037dbfbadea3448"
        },
        "date": 1796916081711,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 64056.776692708336,
            "unit": "ns",
            "range": "± 451.17896144206856"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 6065133.588541667,
            "unit": "ns",
            "range": "± 14307.864205151567"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 6.162634228666623,
            "unit": "ns",
            "range": "± 0.14116094387064823"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.37079303711652756,
            "unit": "ns",
            "range": "± 0.1382614773262495"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 10.88971013824145,
            "unit": "ns",
            "range": "± 0.20729722723438712"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 6.740818167726199,
            "unit": "ns",
            "range": "± 0.23777956960593744"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.694326711197694,
            "unit": "ns",
            "range": "± 0.034677372156424476"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 9568.405548095703,
            "unit": "ns",
            "range": "± 45.606257073521554"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "1147e608d940cebd13155a3ee819f78181de8bb5",
          "message": "fix!: built-in pre-actions clear nested-collection tables too (#606) (#808)\n\nPreAction.DeleteAllRecords and PreAction.TruncateTable cleared only the\ndestination table, so a re-run truncate-and-load job duplicated child rows\nand a child FK to the parent made the parent clear fail. They now issue one\nstatement per table the load writes, children before parents, each table\nonce, and work on a [NotMapped] root that only carries nested collections.\n\nTRUNCATE still cannot clear a table an FK references; the docs point FK\nschemas to DeleteAllRecords, and an integration test pins SQL Server's\nrefusal (error 4712).\n\nCloses #606\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-10T22:04:22-05:00",
          "tree_id": "6bfb2773bc6bb462884b2ee6f9058af9d02d0d64",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/1147e608d940cebd13155a3ee819f78181de8bb5"
        },
        "date": 1796958434540,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 67438.64725748698,
            "unit": "ns",
            "range": "± 419.32702525937964"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 6180147.328125,
            "unit": "ns",
            "range": "± 21510.280237429757"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 6.158600429693858,
            "unit": "ns",
            "range": "± 0.13058829000309521"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.5398264899849892,
            "unit": "ns",
            "range": "± 0.004538255442981968"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 11.696726699670156,
            "unit": "ns",
            "range": "± 0.10382243114994241"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 5.815728177626927,
            "unit": "ns",
            "range": "± 0.22774256815300545"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.666466772556305,
            "unit": "ns",
            "range": "± 0.028941518097724873"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10354.855021158854,
            "unit": "ns",
            "range": "± 914.5491369097263"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "fc2ab8ee2ef1c77de637b1576605e72c97998394",
          "message": "perf: start row buffers small and reuse the nested-table buffer (#607) (#814)\n\n* perf: start row buffers small and reuse the nested-table buffer (#607)\n\nRow buffers were allocated at BatchSize capacity before the first row, and\nthe nested-table buffer was re-created at that size for every parent batch\nand after every flush. Buffers now start at min(BatchSize, 1024), double up\nto BatchSize (never past it, and never shrinking below a buffer a lowered\nBatchSize left larger), and the nested buffer is created at the first child\nand cleared after each flush. Value-type batches are boxed into an\nexact-size array instead of Cast<object>().ToArray().\n\nNew BufferAllocationBenchmarks measure a small load with a huge BatchSize\nand a parent/child load across many parent batches.\n\nCloses #607\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\n\n* perf: record the #607 allocation measurements\n\nBenchmarkDotNet ShortRun, --memory, net10.0, NoOp wrapper, same machine,\nbefore = main 1147e60, after = this branch (3a2f370):\n\n  Benchmark                                   Children  Before      After\n  ------------------------------------------  --------  ----------  ---------\n  SmallLoad_with_large_BatchSize                     0  15,627 KB     9.4 KB\n    (10 rows, BatchSize 1,000,000)\n  SmallLoad_with_large_BatchSize                     3  15,629 KB    19.5 KB\n  ParentChild_load_over_many_parent_batches          0     642 KB     485 KB\n    (20,000 parents, BatchSize 1,000)\n  ParentChild_load_over_many_parent_batches          3   4,570 KB   4,098 KB\n  LoaderBenchmarks.LoadAsync (1,000 rows)            -   157.6 KB    87.5 KB\n  LoaderBenchmarks.LoadAsync (100,000 rows)          -   7,897 KB   8,017 KB\n\nThe only increase (+120 KB, +1.5%) is a one-time cost on loads that fill a\nwhole default batch: the first batch grows 1,024 -> 2,048 -> 4,096 ->\n8,192 -> 10,000 slots, then the buffer is reused at full size. Mean times\nwere within ShortRun noise in both directions, so no time change is claimed.\n\nRefs #607\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\n\n---------\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-11T08:39:32-05:00",
          "tree_id": "cbd7eb2d3926215bb5326a1ea199933e2e4f1733",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/fc2ab8ee2ef1c77de637b1576605e72c97998394"
        },
        "date": 1796996567333,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.SmallLoad_with_large_BatchSize(ChildrenPerParent: 0)",
            "value": 1488.4134146372478,
            "unit": "ns",
            "range": "± 47.0033194697551"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.ParentChild_load_over_many_parent_batches(ChildrenPerParent: 0)",
            "value": 845084.8365885416,
            "unit": "ns",
            "range": "± 5973.948628339322"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.SmallLoad_with_large_BatchSize(ChildrenPerParent: 3)",
            "value": 3455.4621912638345,
            "unit": "ns",
            "range": "± 149.64874290285206"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.ParentChild_load_over_many_parent_batches(ChildrenPerParent: 3)",
            "value": 3038377.4869791665,
            "unit": "ns",
            "range": "± 16602.006839008773"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 63547.8505452474,
            "unit": "ns",
            "range": "± 235.8981436563628"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 6289015.158854167,
            "unit": "ns",
            "range": "± 29908.48150489438"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 6.177130413552125,
            "unit": "ns",
            "range": "± 0.05030708436534488"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.5281056476136049,
            "unit": "ns",
            "range": "± 0.028362644376646266"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 10.38387223581473,
            "unit": "ns",
            "range": "± 0.0898420368873602"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 6.19264521698157,
            "unit": "ns",
            "range": "± 0.38490777194080966"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.5681058938304584,
            "unit": "ns",
            "range": "± 0.046647105286410605"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 9712.858759562174,
            "unit": "ns",
            "range": "± 144.20307597259472"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "5a6e87b79fc423a958023dd9c308c1ce43c7247d",
          "message": "chore: clear InspectCode alerts 1322-1324 and 1331 (#816)\n\n1331 (RedundantUsingDirective, SqlBulkCopyLoader.cs:5): #814 replaced the\nloader's last LINQ call, Cast<object>().ToArray(), with BoxBatch, which\nleft `using System.Linq;` unused. Removed.\n\n1322-1324 (NotAccessedPositionalProperty.Global, tools/GcProfileWorkload/\nWidget.cs): #797 made Widget a positional record to clear\nUnusedAutoPropertyAccessor.Global, and InspectCode then reported the same\nfact - nothing reads the properties at compile time - under this rule.\nThe loader reads them through reflection, so Widget now carries\n[UsedImplicitly(ImplicitUseTargetFlags.WithMembers)] (JetBrains.Annotations\n2026.2.0, PrivateAssets=all, the version Tests.Concurrency already uses),\nwhich scopes the exemption to this one type.\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-11T11:01:16-05:00",
          "tree_id": "6161857da4376e4f1ab321fbe9270f6b7c846b27",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/5a6e87b79fc423a958023dd9c308c1ce43c7247d"
        },
        "date": 1797005067213,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.SmallLoad_with_large_BatchSize(ChildrenPerParent: 0)",
            "value": 1518.755635579427,
            "unit": "ns",
            "range": "± 13.886145743381858"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.ParentChild_load_over_many_parent_batches(ChildrenPerParent: 0)",
            "value": 1084696.6907552083,
            "unit": "ns",
            "range": "± 18196.471800901214"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.SmallLoad_with_large_BatchSize(ChildrenPerParent: 3)",
            "value": 3456.6068572998047,
            "unit": "ns",
            "range": "± 6.592362121017903"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.ParentChild_load_over_many_parent_batches(ChildrenPerParent: 3)",
            "value": 3762421.9388020835,
            "unit": "ns",
            "range": "± 58998.07058933922"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 75234.28784179688,
            "unit": "ns",
            "range": "± 154.00884913604233"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7599273.354166667,
            "unit": "ns",
            "range": "± 27096.803131410226"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.16306401292483,
            "unit": "ns",
            "range": "± 0.0856118883111356"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6625510007143021,
            "unit": "ns",
            "range": "± 0.006793705302218498"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 12.792681823174158,
            "unit": "ns",
            "range": "± 0.08854740043703517"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 6.60051092505455,
            "unit": "ns",
            "range": "± 0.031268681547934135"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.737528224786123,
            "unit": "ns",
            "range": "± 0.014887007110645027"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10558.949412027994,
            "unit": "ns",
            "range": "± 47.541547044466796"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "3fc97b0ce5a65e364f9b81f4b3e6b6054e58dc12",
          "message": "feat!: reject unsupported property types when the map is built (#658) (#817)\n\nA public readable, non-[NotMapped] property that is neither a supported\ncolumn type nor a collection of a mappable class used to be skipped and\nreported as warning event 107 (#601, #657). The owner's 2026-11-20 decision\nwas to make it an error in the next breaking release; #808 already made the\nnext release breaking.\n\nTypeMap.Create now throws InvalidOperationException naming the type and the\nproperties, on the reflection path and the [BulkCopyable] descriptor path\n(from GeneratedTypeDescriptor.SkippedPropertyNames), so the two paths still\nagree. TypeMap.SkippedPropertyNames (internal) and event 107 are removed;\nthe loader's map walk now only emits the #735 no-columns warning.\ngetting-started.md and the GeneratedTypeDescriptor docs describe the throw.\n\nTests that built maps from such types now pin the throw and its message,\nwhich still kills the mutants they were written for; a new test covers the\nno-columns warning's nested walk and its once-per-type dedup.\n\nCloses #658\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-11T15:33:18-05:00",
          "tree_id": "e271a01e4e704ad9ebb018d02b3c4eff89735118",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/3fc97b0ce5a65e364f9b81f4b3e6b6054e58dc12"
        },
        "date": 1797021391960,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.SmallLoad_with_large_BatchSize(ChildrenPerParent: 0)",
            "value": 1633.9734020233154,
            "unit": "ns",
            "range": "± 35.883799125370295"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.ParentChild_load_over_many_parent_batches(ChildrenPerParent: 0)",
            "value": 1039100.5807291666,
            "unit": "ns",
            "range": "± 514.4594350763733"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.SmallLoad_with_large_BatchSize(ChildrenPerParent: 3)",
            "value": 3589.609837849935,
            "unit": "ns",
            "range": "± 69.47951219950615"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.ParentChild_load_over_many_parent_batches(ChildrenPerParent: 3)",
            "value": 3542124.9778645835,
            "unit": "ns",
            "range": "± 13570.10722419152"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 76488.50207519531,
            "unit": "ns",
            "range": "± 148.35589705519175"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7522436.630208333,
            "unit": "ns",
            "range": "± 15009.285365398047"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.145064676801363,
            "unit": "ns",
            "range": "± 0.04500564412703647"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6659854377309481,
            "unit": "ns",
            "range": "± 0.011952100450797542"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.150063157081604,
            "unit": "ns",
            "range": "± 0.07333858585468596"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 13.857321495811144,
            "unit": "ns",
            "range": "± 1.189370738074229"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.756063354512056,
            "unit": "ns",
            "range": "± 0.0459527462359068"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10934.429565429688,
            "unit": "ns",
            "range": "± 80.02662027500118"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "f7d2e84e1769f634acafebe03177f6c80507ffe4",
          "message": "release: v0.12.0 (#819)\n\nMINOR bump per the 0.x release policy. Two breaking changes:\n- PreAction.DeleteAllRecords / TruncateTable now clear every table the load\n  writes, nested tables included (#606).\n- Building the column map now throws for a property whose type is not a\n  supported column type, instead of skipping it with warning event 107 (#658).\n\nAssembles the 10 changelog fragments into CHANGELOG.md and bumps <Version>\nto 0.12.0. No PublicAPI.Unshipped entries to fold.\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-12T10:59:35-05:00",
          "tree_id": "c29b11257ea5edaf239d510b659db9b5da2e6e4f",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/f7d2e84e1769f634acafebe03177f6c80507ffe4"
        },
        "date": 1797091393302,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.SmallLoad_with_large_BatchSize(ChildrenPerParent: 0)",
            "value": 2174.453858693441,
            "unit": "ns",
            "range": "± 27.67318446055618"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.ParentChild_load_over_many_parent_batches(ChildrenPerParent: 0)",
            "value": 1079783.017578125,
            "unit": "ns",
            "range": "± 4037.3763321999195"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.SmallLoad_with_large_BatchSize(ChildrenPerParent: 3)",
            "value": 4873.792368570964,
            "unit": "ns",
            "range": "± 34.04040059076897"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.ParentChild_load_over_many_parent_batches(ChildrenPerParent: 3)",
            "value": 4123250.3125,
            "unit": "ns",
            "range": "± 24590.535178038444"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 82285.17712402344,
            "unit": "ns",
            "range": "± 218.40656242714638"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 10131838.989583334,
            "unit": "ns",
            "range": "± 84628.34021089888"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 6.276449461778005,
            "unit": "ns",
            "range": "± 0.08566144544142976"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 1.1277721300721169,
            "unit": "ns",
            "range": "± 0.013823697076298207"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.484560132026672,
            "unit": "ns",
            "range": "± 0.013950722514836724"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 7.194249456127484,
            "unit": "ns",
            "range": "± 0.058145826338254915"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.5811353251338005,
            "unit": "ns",
            "range": "± 0.015174029887056564"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 11473.557678222656,
            "unit": "ns",
            "range": "± 115.82074087866627"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "a510313de89677b31cba235382b0dabce9d11a44",
          "message": "chore(pack): advance PackageValidation baseline to 0.12.0 (#820)\n\nv0.12.0 is on nuget.org (flatcontainer 200), so the next release validates\nits API surface against what actually shipped.\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-12T12:44:32-05:00",
          "tree_id": "28bbfcbb9a00640b6be5dba640c233af71e52808",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/a510313de89677b31cba235382b0dabce9d11a44"
        },
        "date": 1797097672430,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.SmallLoad_with_large_BatchSize(ChildrenPerParent: 0)",
            "value": 1394.2692375183105,
            "unit": "ns",
            "range": "± 41.799705983112226"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.ParentChild_load_over_many_parent_batches(ChildrenPerParent: 0)",
            "value": 834263.1090494791,
            "unit": "ns",
            "range": "± 6824.9990916563365"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.SmallLoad_with_large_BatchSize(ChildrenPerParent: 3)",
            "value": 2966.9705530802407,
            "unit": "ns",
            "range": "± 9.734003166054569"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.ParentChild_load_over_many_parent_batches(ChildrenPerParent: 3)",
            "value": 2965974.7291666665,
            "unit": "ns",
            "range": "± 13713.284273708961"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 64777.82287597656,
            "unit": "ns",
            "range": "± 148.8356979180067"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 6186774.4375,
            "unit": "ns",
            "range": "± 19446.937661096985"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 6.0933262556791306,
            "unit": "ns",
            "range": "± 0.03750873075095716"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.5324817237754663,
            "unit": "ns",
            "range": "± 0.013974972767764599"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 10.087572276592255,
            "unit": "ns",
            "range": "± 0.05453514309226686"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 5.6101633707682295,
            "unit": "ns",
            "range": "± 0.1610579170832368"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.383914940059185,
            "unit": "ns",
            "range": "± 0.0032212450531645537"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 9810.142659505209,
            "unit": "ns",
            "range": "± 44.240556335979505"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "7610695266a5354f4b74a8bc1348cb3e61ec936a",
          "message": "fix(inspectcode): mark polyfill getters [UsedImplicitly] (alerts 1279-1281) (#821)\n\nThe UnconditionalSuppressMessageAttribute polyfill's Category, CheckId and\nJustification getters are read by trim/AOT tooling, never by source here.\nThey carried \"// ReSharper disable once UnusedAutoPropertyAccessor.Global\",\nbut InspectCode did not honour it on every run: main f7d2e84's SARIF reported\nall three with no suppressions, while #820's run on the same commit reported 0.\n\nUse an in-source JetBrains.Annotations.UsedImplicitlyAttribute instead:\ninternal, [Conditional(\"JETBRAINS_ANNOTATIONS\")] so nothing reaches the\ncompiled assembly, and compiled only under the polyfill's own\n#if !NET5_0_OR_GREATER. No package dependency is added.\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-12T13:17:49-05:00",
          "tree_id": "9cd7a94cab203afdaf9a04898c31bd4706e1c9ab",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/7610695266a5354f4b74a8bc1348cb3e61ec936a"
        },
        "date": 1797099666745,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.SmallLoad_with_large_BatchSize(ChildrenPerParent: 0)",
            "value": 1076.0050799051921,
            "unit": "ns",
            "range": "± 13.739129860407315"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.ParentChild_load_over_many_parent_batches(ChildrenPerParent: 0)",
            "value": 666741.9759114584,
            "unit": "ns",
            "range": "± 1758.3892658871005"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.SmallLoad_with_large_BatchSize(ChildrenPerParent: 3)",
            "value": 2624.645081837972,
            "unit": "ns",
            "range": "± 100.75314146995278"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.ParentChild_load_over_many_parent_batches(ChildrenPerParent: 3)",
            "value": 2280136.1653645835,
            "unit": "ns",
            "range": "± 11764.992708411484"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 50140.2646077474,
            "unit": "ns",
            "range": "± 174.1239141225795"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 4863587.481770833,
            "unit": "ns",
            "range": "± 9187.440067849451"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 4.77309176325798,
            "unit": "ns",
            "range": "± 0.06278354389840421"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.5086760794123014,
            "unit": "ns",
            "range": "± 0.033126613570370236"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 9.33765359222889,
            "unit": "ns",
            "range": "± 0.1890102070307367"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 5.048703307906787,
            "unit": "ns",
            "range": "± 0.288785177638451"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 0.7954540054003397,
            "unit": "ns",
            "range": "± 0.016908699421340243"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 8090.23988087972,
            "unit": "ns",
            "range": "± 52.07016720690781"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "fb631e2642cbc52c030e6d49483ac38a9def9ba4",
          "message": "ci(inspectcode): src/.editorconfig scopes CheckNamespace off for Polyfills — protected-only (#826)\n\nExtracted from #823 so the protected file merges on its own and #823's code\nchanges merge without an admin bypass. Code-scanning alert 1332.\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-13T14:49:05-05:00",
          "tree_id": "a04f88012d03f28b3aed6503c701634e4eb02021",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/fb631e2642cbc52c030e6d49483ac38a9def9ba4"
        },
        "date": 1797191534542,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.SmallLoad_with_large_BatchSize(ChildrenPerParent: 0)",
            "value": 1687.4841531117756,
            "unit": "ns",
            "range": "± 47.73969551115986"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.ParentChild_load_over_many_parent_batches(ChildrenPerParent: 0)",
            "value": 1043802.837890625,
            "unit": "ns",
            "range": "± 9372.678766387173"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.SmallLoad_with_large_BatchSize(ChildrenPerParent: 3)",
            "value": 3688.343797047933,
            "unit": "ns",
            "range": "± 49.71973393513502"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.ParentChild_load_over_many_parent_batches(ChildrenPerParent: 3)",
            "value": 3650403.0533854165,
            "unit": "ns",
            "range": "± 150031.49212659997"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 77966.59688313802,
            "unit": "ns",
            "range": "± 289.45939759765145"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7654778.0234375,
            "unit": "ns",
            "range": "± 7021.399605694834"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 8.13580571115017,
            "unit": "ns",
            "range": "± 0.06638179504847351"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.6748434801896414,
            "unit": "ns",
            "range": "± 0.018188972912018965"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 13.319818605979284,
            "unit": "ns",
            "range": "± 0.20275868141443393"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 13.3490791618824,
            "unit": "ns",
            "range": "± 0.7089504532640716"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.74297192444404,
            "unit": "ns",
            "range": "± 0.04116152120486626"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 11125.930557250977,
            "unit": "ns",
            "range": "± 154.85155042095258"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "eab9bee902547ca2718b4b0629313a36ac1ddbef",
          "message": "fix(inspectcode): scope CheckNamespace off for Polyfills (alert 1332) (#823)\n\n* ci(inspectcode): src/.editorconfig scopes CheckNamespace off for Polyfills — protected-only\n\nPolyfills declare the namespace they stand in for, not their folder's. The\nper-file \"// ReSharper disable once CheckNamespace\" comments are not honoured\non every CI InspectCode run (main 7610695 raised alert 1332), so the exception\nmoves to config: resharper_check_namespace_highlighting = none scoped to\n[**/Polyfills/*.cs], the mechanism the root .editorconfig uses for tests/ and\nexamples/. Protected-only so the Protected Files Guard passes; the comment\nremovals follow in #822.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\n\n* fix(inspectcode): scope CheckNamespace off for Polyfills in src/.editorconfig (alert 1332) (#822)\n\n* fix(inspectcode): scope CheckNamespace off for Polyfills in src/.editorconfig (alert 1332)\n\nPolyfills must declare the namespace they stand in for (System.Diagnostics.\nCodeAnalysis, System.Runtime.CompilerServices, JetBrains.Annotations), not the\none matching their folder. Each file carried \"// ReSharper disable once\nCheckNamespace\", but CI InspectCode does not honour those comments on every\nrun: main 7610695 reported CheckNamespace on UsedImplicitlyAttribute.cs:11\n(alert 1332) although #821's own run on the same code reported nothing.\n\nMove the exception to config: a new src/.editorconfig with\nresharper_check_namespace_highlighting = none scoped to **/Polyfills/*.cs (the\nsame mechanism the root .editorconfig uses for tests/ and examples/), and drop\nthe five per-file comments so there is one spelling.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\n\n* fix(inspectcode): mark RequiresUnreferencedCode polyfill's Message [UsedImplicitly]\n\n#822's InspectCode run reported UnusedAutoPropertyAccessor.Global on\nRequiresUnreferencedCodeAttribute.Message: its \"disable once\" comment ran on\nto a second comment line and was not honoured. Same fix as #821.\nsrc/.editorconfig now comes from the protected-only #823 (merged into this\nbranch); this PR keeps only the comment removals, this getter and the fragment.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\n\n---------\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>\n\n---------\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-13T17:24:24-05:00",
          "tree_id": "8e22256650b2f547daf38749781a90f057647ee4",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/eab9bee902547ca2718b4b0629313a36ac1ddbef"
        },
        "date": 1797200856120,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.SmallLoad_with_large_BatchSize(ChildrenPerParent: 0)",
            "value": 989.025520324707,
            "unit": "ns",
            "range": "± 8.022917227549348"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.ParentChild_load_over_many_parent_batches(ChildrenPerParent: 0)",
            "value": 599286.2298177084,
            "unit": "ns",
            "range": "± 15996.124295178446"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.SmallLoad_with_large_BatchSize(ChildrenPerParent: 3)",
            "value": 2012.9077123006184,
            "unit": "ns",
            "range": "± 160.5051259796224"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.ParentChild_load_over_many_parent_batches(ChildrenPerParent: 3)",
            "value": 2157488.3828125,
            "unit": "ns",
            "range": "± 116008.52143152656"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 54919.91286214193,
            "unit": "ns",
            "range": "± 765.0411346489323"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 4316655.802083333,
            "unit": "ns",
            "range": "± 74134.73990821172"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 4.266039632260799,
            "unit": "ns",
            "range": "± 0.05478434673556609"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.44755252699057263,
            "unit": "ns",
            "range": "± 0.0037398317490041576"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 7.876800999045372,
            "unit": "ns",
            "range": "± 0.2735072816173918"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 4.154325028260549,
            "unit": "ns",
            "range": "± 0.22563367887524716"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 0.9803238039215406,
            "unit": "ns",
            "range": "± 0.018668146107647283"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 6683.088340759277,
            "unit": "ns",
            "range": "± 98.87267545898061"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "210299580+Chris-Wolfgang@users.noreply.github.com",
            "name": "Chris Wolfgang",
            "username": "Chris-Wolfgang"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "00a0abb8149c9f44956b7b067338ab819ef0ed9c",
          "message": "refactor: retire per-component progress-timer plumbing (TestKit timer harness) (#833)\n\nThe loader drops its internal timer-injection constructor parameter, the\ntimer field and handler, and its CreateProgressTimer override. The base\nclass owns the timer; the one test that drove ticks uses TestKit's\nManualProgressTimerCore via WithManualProgressTimer.\n\nPart of Chris-Wolfgang/ETL-Abstractions#352\n\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-21T18:55:53-05:00",
          "tree_id": "8a5c5eec187bdd6c95827a71cc60c6e463e619c7",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/00a0abb8149c9f44956b7b067338ab819ef0ed9c"
        },
        "date": 1797897547889,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.SmallLoad_with_large_BatchSize(ChildrenPerParent: 0)",
            "value": 1178.5540370941162,
            "unit": "ns",
            "range": "± 7.222848199069994"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.ParentChild_load_over_many_parent_batches(ChildrenPerParent: 0)",
            "value": 734306.056640625,
            "unit": "ns",
            "range": "± 2754.913138532653"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.SmallLoad_with_large_BatchSize(ChildrenPerParent: 3)",
            "value": 2838.903205871582,
            "unit": "ns",
            "range": "± 6.02705582766079"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.ParentChild_load_over_many_parent_batches(ChildrenPerParent: 3)",
            "value": 2779743.0794270835,
            "unit": "ns",
            "range": "± 5500.019607614881"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 55158.678731282555,
            "unit": "ns",
            "range": "± 485.3656793538868"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 5430714.111979167,
            "unit": "ns",
            "range": "± 54876.86631177976"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 5.39529321094354,
            "unit": "ns",
            "range": "± 0.025560554897640385"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 1.082238455613454,
            "unit": "ns",
            "range": "± 0.01486826166385246"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 9.661844581365585,
            "unit": "ns",
            "range": "± 0.08096801323470455"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 6.156311581532161,
            "unit": "ns",
            "range": "± 0.03574181367259567"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 1.7499237085382144,
            "unit": "ns",
            "range": "± 0.005436220687867488"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 6797.5063069661455,
            "unit": "ns",
            "range": "± 12.856923703953056"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "49699333+dependabot[bot]@users.noreply.github.com",
            "name": "dependabot[bot]",
            "username": "dependabot[bot]"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "fc87d27fd8b0c22501f8f6bd4ec374d1981f0060",
          "message": "Bump the dotnet-dependencies group with 8 updates (#908)\n\nBumps dotnet-counters from 10.0.750501 to 11.0.756701\nBumps dotnet-reportgenerator-globaltool from 5.6.3 to 5.6.4\nBumps dotnet-symbol from 10.0.750501 to 11.0.756701\nBumps jetbrains.resharper.globaltools from 2026.3.1 to 2026.3.2\nBumps Meziantou.Analyzer from 3.0.357 to 3.0.362\nBumps Wolfgang.Etl.Abstractions from 0.29.0 to 0.30.0\nBumps Wolfgang.Etl.TestKit from 0.29.0 to 0.30.0\nBumps Wolfgang.Etl.TestKit.Xunit from 0.29.0 to 0.30.0\n\n---\nupdated-dependencies:\n- dependency-name: dotnet-counters\n  dependency-version: 11.0.756701\n  dependency-type: direct:production\n  update-type: version-update:semver-major\n  dependency-group: dotnet-dependencies\n- dependency-name: dotnet-reportgenerator-globaltool\n  dependency-version: 5.6.4\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: dotnet-symbol\n  dependency-version: 11.0.756701\n  dependency-type: direct:production\n  update-type: version-update:semver-major\n  dependency-group: dotnet-dependencies\n- dependency-name: jetbrains.resharper.globaltools\n  dependency-version: 2026.3.2\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: Meziantou.Analyzer\n  dependency-version: 3.0.362\n  dependency-type: direct:production\n  update-type: version-update:semver-patch\n  dependency-group: dotnet-dependencies\n- dependency-name: Wolfgang.Etl.Abstractions\n  dependency-version: 0.30.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: Wolfgang.Etl.TestKit\n  dependency-version: 0.30.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n- dependency-name: Wolfgang.Etl.TestKit.Xunit\n  dependency-version: 0.30.0\n  dependency-type: direct:production\n  update-type: version-update:semver-minor\n  dependency-group: dotnet-dependencies\n...\n\nSigned-off-by: dependabot[bot] <support@github.com>\nCo-authored-by: dependabot[bot] <49699333+dependabot[bot]@users.noreply.github.com>\nCo-authored-by: Chris Wolfgang <210299580+Chris-Wolfgang@users.noreply.github.com>",
          "timestamp": "2026-12-24T18:58:18-05:00",
          "tree_id": "d5fd8321b3873a5c3457fdc2de237cb1a8c1ea62",
          "url": "https://github.com/Chris-Wolfgang/ETL-SqlBulkCopy/commit/fc87d27fd8b0c22501f8f6bd4ec374d1981f0060"
        },
        "date": 1798157060973,
        "tool": "benchmarkdotnet",
        "benches": [
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.SmallLoad_with_large_BatchSize(ChildrenPerParent: 0)",
            "value": 1880.4847933451335,
            "unit": "ns",
            "range": "± 23.43761983148212"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.ParentChild_load_over_many_parent_batches(ChildrenPerParent: 0)",
            "value": 949769.8639322916,
            "unit": "ns",
            "range": "± 2568.619403963953"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.SmallLoad_with_large_BatchSize(ChildrenPerParent: 3)",
            "value": 4212.460467020671,
            "unit": "ns",
            "range": "± 40.950616728358405"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.BufferAllocationBenchmarks.ParentChild_load_over_many_parent_batches(ChildrenPerParent: 3)",
            "value": 3350758.59375,
            "unit": "ns",
            "range": "± 16933.02570432531"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 1000)",
            "value": 72836.38313802083,
            "unit": "ns",
            "range": "± 349.4507397501473"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.LoaderBenchmarks.LoadAsync(RecordCount: 100000)",
            "value": 7276521,
            "unit": "ns",
            "range": "± 226689.08577877335"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Reference",
            "value": 5.873628343145053,
            "unit": "ns",
            "range": "± 0.033493680998750934"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Reference",
            "value": 0.7298328181107839,
            "unit": "ns",
            "range": "± 0.013106787908776217"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Reflection_Value_Boxed",
            "value": 12.70765084028244,
            "unit": "ns",
            "range": "± 0.08217295030047193"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.PropertyGetterBenchmarks.Compiled_Value_Boxed",
            "value": 7.839433322350184,
            "unit": "ns",
            "range": "± 0.08492726016990035"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.FullSpan_FastPath(Size: 10000)",
            "value": 2.2539962654312453,
            "unit": "ns",
            "range": "± 0.04335774959854497"
          },
          {
            "name": "Wolfgang.Etl.SqlBulkCopy.Benchmarks.SliceListBenchmarks.PartialSlice_Copy(Size: 10000)",
            "value": 10260.293462117514,
            "unit": "ns",
            "range": "± 165.63695391757525"
          }
        ]
      }
    ]
  }
}