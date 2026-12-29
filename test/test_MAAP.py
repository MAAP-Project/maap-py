from unittest import TestCase
from maap.maap import MAAP
from unittest.mock import MagicMock
import re

import pytest


@pytest.mark.parametrize("legacy, replacement", [
    ("searchGranule", "search_granule(limit=20, **kwargs)"),
    ("downloadGranule", 'download_granule(online_access_url, destination_path=".", overwrite=False)'),
    ("getCallFromEarthdataQuery", "get_call_from_earthdata_query(query, variable_name='maap', limit=1000)"),
    ("getCallFromCmrUri", "get_call_from_cmr_uri(search_url, variable_name='maap', limit=1000, search='granule')"),
    ("searchCollection", "search_collection(limit=100, **kwargs)"),
    ("getQueues", "get_queues()"),
    ("uploadFiles", "upload_files(filenames)"),
    ("listAlgorithms", "list_algorithms()"),
    ("describeAlgorithm", "describe_algorithm(process_id)"),
    ("deleteAlgorithm", "delete_algorithm(process_id)"),
    ("submitJob", "submit_job(process_id, inputs, queue)"),
    ("getJobStatus", "get_job_status(job_id)"),
    ("cancelJob", "cancel_job(job_id, wait_for_completion=False)"),
    ("getJobResult", "get_job_result(job_id)"),
    ("listJobs", "list_jobs() with appropriate keyword arguments"),
    ("getJobMetrics", "get_job_metrics(job_id)"),
])
@pytest.mark.parametrize("args, kwargs", [
    ((), {}),
    (("example", 1), {}),
    ((), {"limit": 1}),
], ids=["empty", "positional", "keyword"])
def test_legacy_method(legacy, replacement, args, kwargs):
    """Legacy calls should explain how to migrate without contacting MAAP."""
    client = MAAP.__new__(MAAP)
    assert callable(getattr(MAAP, replacement.split("(")[0]))
    with pytest.raises(Exception) as exc:
        getattr(client, legacy)(*args, **kwargs)
    assert exc.type is Exception
    assert str(exc.value) == f"{legacy}() is no longer supported. Use {replacement} instead."


class TestMAAP(TestCase):
    @classmethod
    def setUpClass(cls):
        config_file_path = "./maap.cfg"

        cls.maap = MAAP()

    def test_getProfile(self):
        results = self.maap.profile.account_info()

        self.assertTrue(results['id'] > 0)

    def test_genFromEarthdata(self):
        input = """
            {
             "p": "C1200015068-NASA_MAAP!C1200090707-NASA_MAAP!C1200015148-NASA_MAAP",
             "pg": [
              {
               "exclude": {
                "echo_granule_id": [
                 "G1200015109-NASA_MAAP",
                 "G1200015110-NASA_MAAP"
                ]
               }
              }
             ],
             "m": "-87.55224609375!75.30249023437501!0!1!0!0,2",
             "processing_level_id_h": [
              "1A",
              "1B",
              "2",
              "4"
             ],
             "instrument_h": [
              "LVIS",
              "UAVSAR"
             ],
             "platform_h": [
              "AIRCRAFT",
              "B-200",
              "COMPUTERS"
             ],
             "data_center_h": [
              "MAAP Data Management Team"
             ],
             "bounding_box": "-35.4375,-55.6875,-80.4375,37.6875"
            }
        """

        var_name = 'maapVar'
        testResult = self.maap.get_call_from_earthdata_query(query=input, variable_name=var_name)
        self.assertTrue(
            testResult == var_name + '.search_granule('\
                'processing_level_id="1A|1B|2|4", '\
                'instrument="LVIS|UAVSAR", '\
                'platform="AIRCRAFT|B-200|COMPUTERS", '\
                'data_center="MAAP Data Management Team", '\
                'bounding_box="-35.4375,-55.6875,-80.4375,37.6875")')

    def test_upload_files(self):
        self.maap._upload_s3 = MagicMock(return_value=None)
        result = self.maap.upload_files(['test/s3-upload-testfile1.txt', 'test/s3-upload-testfile2.txt'])
        upload_msg_regex = re.compile('Upload file subdirectory: .+ \\(keep a record of this if you want to share these files with other users\\)')
        self.assertTrue(re.match(upload_msg_regex, result))

    def test_edc_credentials(self):
        results = self.maap.aws.earthdata_s3_credentials('https://data.lpdaac.earthdatacloud.nasa.gov/s3credentials');
        self.assertTrue(results != 'unauthorized' and len(results) > 0)

    def test_executeQuery(self):
        response = self.maap.executeQuery(
            src={
                "Collection": {
                    "ShortName": "GEDI Cal/Val Field Data_1",
                    "VersionId": "001"
                }
            },
            query={
                "bbox": [
                -122.6,
                38.4,
                -122.5,
                38.5
                ],
                "fields": ['project', 'plot', 'p.geom']
            }
        )
        self.assertEqual(
            response.json(),
            [
                {
                    "project":"usa_sonoma",
                    "plot":"11",
                    "p.geom":"POINT(538336.000000 4257761.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"23",
                    "p.geom":"POINT(538276.000000 4257822.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"45",
                    "p.geom":"POINT(539261.000000 4257132.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"49",
                    "p.geom":"POINT(538274.000000 4257876.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"4",
                    "p.geom":"POINT(537433.000000 4257430.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"18",
                    "p.geom":"POINT(537765.000000 4257253.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"45",
                    "p.geom":"POINT(539261.000000 4257132.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"48",
                    "p.geom":"POINT(538727.000000 4257633.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"12a",
                    "p.geom":"POINT(538128.000000 4257546.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"4",
                    "p.geom":"POINT(537433.000000 4257430.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"18",
                    "p.geom":"POINT(537765.000000 4257253.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"45",
                    "p.geom":"POINT(539261.000000 4257132.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"45",
                    "p.geom":"POINT(539261.000000 4257132.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"12a",
                    "p.geom":"POINT(538128.000000 4257546.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"11",
                    "p.geom":"POINT(538336.000000 4257761.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"23",
                    "p.geom":"POINT(538276.000000 4257822.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"45",
                    "p.geom":"POINT(539261.000000 4257132.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"49",
                    "p.geom":"POINT(538274.000000 4257876.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"11",
                    "p.geom":"POINT(538336.000000 4257761.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"18",
                    "p.geom":"POINT(537765.000000 4257253.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"45",
                    "p.geom":"POINT(539261.000000 4257132.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"49",
                    "p.geom":"POINT(538274.000000 4257876.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"8a",
                    "p.geom":"POINT(537587.000000 4257361.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"11",
                    "p.geom":"POINT(538336.000000 4257761.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"36",
                    "p.geom":"POINT(539266.000000 4257157.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"45",
                    "p.geom":"POINT(539261.000000 4257132.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"49",
                    "p.geom":"POINT(538274.000000 4257876.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"4",
                    "p.geom":"POINT(537433.000000 4257430.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"18",
                    "p.geom":"POINT(537765.000000 4257253.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"45",
                    "p.geom":"POINT(539261.000000 4257132.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"48",
                    "p.geom":"POINT(538727.000000 4257633.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"8a",
                    "p.geom":"POINT(537587.000000 4257361.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"4",
                    "p.geom":"POINT(537433.000000 4257430.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"18",
                    "p.geom":"POINT(537765.000000 4257253.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"45",
                    "p.geom":"POINT(539261.000000 4257132.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"48",
                    "p.geom":"POINT(538727.000000 4257633.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"12a",
                    "p.geom":"POINT(538128.000000 4257546.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"4",
                    "p.geom":"POINT(537433.000000 4257430.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"18",
                    "p.geom":"POINT(537765.000000 4257253.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"36",
                    "p.geom":"POINT(539266.000000 4257157.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"48",
                    "p.geom":"POINT(538727.000000 4257633.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"12a",
                    "p.geom":"POINT(538128.000000 4257546.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"11",
                    "p.geom":"POINT(538336.000000 4257761.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"23",
                    "p.geom":"POINT(538276.000000 4257822.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"45",
                    "p.geom":"POINT(539261.000000 4257132.000000)"
                },
                {
                    "project":"usa_sonoma",
                    "plot":"49",
                    "p.geom": "POINT(538274.000000 4257876.000000)"
                }
            ]
        )

