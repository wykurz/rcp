"""The two network volumes of a worker, from the launch template to the proof that they are gone.

A worker is launched with its root volume and two volumes for the cells that copy between
them. Offline: no call reaches AWS.
"""

from datetime import timedelta
from pathlib import Path
import unittest

import yaml

from . import common, durable, durable_aws, large_storage, other_storage
from .test_durable_coordinator import ApiError, Cloud, DATA, INSTANCE, ROOT, configuration, launch_data
from .test_production_stack import launch_context, permits, sequence, statements

GIB = 1024 ** 3


def volume(identity, cloud, *, size, device=None, attached=INSTANCE):
    """A volume as EC2 describes it, with the tags of the cloud's one launch."""
    return dict(VolumeId=identity, Size=size, Tags=[dict(tag) for tag in cloud.instances[0]["Tags"]
                                                    if tag["Key"] != durable.TAG_RUNTIME_PROFILE],
                Attachments=[dict(InstanceId=attached, Device=device)] if device else [])


class EbsLaunchTests(unittest.TestCase):
    """The launch template gives a worker its two volumes, and nothing launches from one that does not."""

    def test_a_worker_is_launched_with_its_root_and_the_two_volumes(self):
        config = configuration()
        data = launch_data(config)
        self.assertEqual(data["BlockDeviceMappings"], [
            dict(DeviceName="/dev/sda1", Ebs=dict(VolumeType="gp3", VolumeSize=16, Encrypted=True,
                                                  KmsKeyId="alias/aws/ebs", DeleteOnTermination=True)),
            *(dict(DeviceName=device, Ebs=dict(VolumeType="gp3", VolumeSize=64, Iops=3000, Throughput=125,
                                               Encrypted=True, KmsKeyId="alias/aws/ebs", DeleteOnTermination=True))
              for device in ("/dev/sdf", "/dev/sdg"))])
        self.assertIs(durable_aws.verify_launch_data(config, data), data)
        # in whatever order they are listed
        data["BlockDeviceMappings"].reverse()
        durable_aws.verify_launch_data(config, data)

    def test_the_volumes_are_what_the_worker_formats_and_what_names_the_storage(self):
        size, iops, throughput = (durable_aws.DATA_VOLUME[key] for key in ("VolumeSize", "Iops", "Throughput"))
        self.assertEqual((size * GIB, iops, throughput),
                         (other_storage.EBS_BYTES, other_storage.EBS_IOPS, other_storage.EBS_THROUGHPUT_MIBPS))
        self.assertEqual(len(durable_aws.DATA_DEVICES), len(large_storage.SIDES))
        self.assertNotEqual(durable_aws.ROOT_VOLUME["VolumeSize"], size)

    def test_a_template_with_other_volumes_launches_nothing(self):
        config = configuration()
        changes = (
            lambda mappings: mappings.pop(),
            lambda mappings: mappings.pop(0),
            lambda mappings: del_all(mappings),
            lambda mappings: mappings.append(dict(mappings[1], DeviceName="/dev/sdh")),
            lambda mappings: mappings.append(dict(mappings[1])),
            lambda mappings: mappings[1].update(DeviceName="/dev/sdh"),
            lambda mappings: mappings[2].update(DeviceName="/dev/sdf"),
            lambda mappings: mappings[1]["Ebs"].update(VolumeSize=65),
            lambda mappings: mappings[1]["Ebs"].update(VolumeType="io2"),
            lambda mappings: mappings[1]["Ebs"].update(Iops=16000),
            lambda mappings: mappings[2]["Ebs"].update(Throughput=1000),
            lambda mappings: mappings[2]["Ebs"].pop("Iops"),
            lambda mappings: mappings[2]["Ebs"].update(Encrypted=False),
            lambda mappings: mappings[2]["Ebs"].update(DeleteOnTermination=False),
            lambda mappings: mappings[2]["Ebs"].update(KmsKeyId="alias/custom"),
            lambda mappings: mappings[2]["Ebs"].update(SnapshotId="snap-" + "0" * 17),
            lambda mappings: mappings[0]["Ebs"].update(VolumeSize=64),
            lambda mappings: mappings[0]["Ebs"].update(Iops=3000),
            lambda mappings: mappings[2].pop("Ebs"),
            lambda mappings: mappings[2].update(VirtualName="ephemeral0"),
            lambda mappings: mappings[2].update(NoDevice=""))
        for index, change in enumerate(changes):
            data = launch_data(config)
            change(data["BlockDeviceMappings"])
            with self.subTest(change=index), self.assertRaisesRegex(ValueError, "unexpected or retained volume"):
                durable_aws.verify_launch_data(config, data)
        cloud = Cloud()
        cloud.api["ec2"].describe_launch_template_versions.return_value["LaunchTemplateVersions"][0][
            "LaunchTemplateData"]["BlockDeviceMappings"].pop()
        with self.assertRaisesRegex(ValueError, "unexpected or retained volume"):
            cloud.coordinator()
        self.assertEqual(cloud.launches, [])

    def test_the_template_of_the_stack_is_the_one_that_is_verified(self):
        template = yaml.safe_load((Path(__file__).with_name("stack.yaml")).read_text())
        mappings = template["Resources"]["LaunchTemplate"]["Properties"]["LaunchTemplateData"]["BlockDeviceMappings"]
        self.assertEqual(mappings, launch_data(configuration())["BlockDeviceMappings"])


def del_all(mappings):
    del mappings[:]


class EbsPermissionTests(unittest.TestCase):
    """What launches workers may create the volumes of the template, and no larger or faster ones."""

    VOLUME = "arn:aws:ec2:us-east-1:123456789012:volume/vol-00000000000000001"

    def permitted(self, **changes):
        context = launch_context() | {"ec2:" + key: value for key, value in changes.items()}
        return permits("CoordinatorRole", "ec2:RunInstances", self.VOLUME,
                       {key: value for key, value in context.items() if value is not None})

    def test_the_root_and_the_two_volumes_may_be_created(self):
        root, data = durable_aws.ROOT_VOLUME, durable_aws.DATA_VOLUME
        # the root names neither figure, and whether EC2 then reports the defaults of its kind is not ours to rely on
        self.assertTrue(self.permitted(VolumeSize=root["VolumeSize"]))
        self.assertTrue(self.permitted(VolumeSize=root["VolumeSize"], VolumeIops=3000, VolumeThroughput=125))
        self.assertTrue(self.permitted(VolumeSize=data["VolumeSize"], VolumeIops=data["Iops"],
                                       VolumeThroughput=data["Throughput"]))
        self.assertEqual((data["VolumeType"], data["Encrypted"]), ("gp3", True))

    def test_the_permission_names_the_sizes_and_the_speed_of_the_template_s_volumes(self):
        # tried values cannot show that no other size is allowed: the statement lists the two, and bounds the speed
        root, data = durable_aws.ROOT_VOLUME, durable_aws.DATA_VOLUME
        [statement] = [entry for entry in statements("CoordinatorRole") if entry["Action"] == "ec2:RunInstances"
                       and any(str(resource).endswith(":volume/*") for resource in sequence(entry["Resource"]))]
        self.assertEqual(statement["Condition"]["NumericEquals"],
                         {"ec2:VolumeSize": [root["VolumeSize"], data["VolumeSize"]]})
        self.assertEqual(statement["Condition"]["NumericLessThanEqualsIfExists"],
                         {"ec2:VolumeIops": data["Iops"], "ec2:VolumeThroughput": data["Throughput"]})

    def test_no_other_volume_may_be_created(self):
        data = dict(VolumeSize=64, VolumeIops=3000, VolumeThroughput=125)
        for change in (dict(VolumeSize=65), dict(VolumeSize=63), dict(VolumeSize=32), dict(VolumeSize=1000),
                       dict(VolumeSize=None), dict(VolumeIops=3001), dict(VolumeIops=16000),
                       dict(VolumeThroughput=126), dict(VolumeThroughput=1000), dict(VolumeType="io2"),
                       dict(VolumeType="gp2"), dict(Encrypted="false"), dict(LaunchTemplate="other")):
            with self.subTest(change=change):
                self.assertFalse(self.permitted(**(data | change)))
        # and none by a call of its own
        self.assertFalse(permits("CoordinatorRole", "ec2:CreateVolume", self.VOLUME,
                                 launch_context() | {"ec2:" + key: value for key, value in data.items()}))


class EbsCleanupTests(unittest.TestCase):
    """The volumes of a run carry its tags as its root does: none is taken for the root, and none may be left."""

    def missing_root(self):
        cloud = Cloud()

        def launch(**parameters):
            response = cloud.run_instances(**parameters)
            response["Instances"][0]["BlockDeviceMappings"] = []
            cloud.instances[0]["BlockDeviceMappings"] = []
            return response

        cloud.api["ec2"].run_instances.side_effect = launch
        cloud.coordinator()
        return cloud

    def tagged(self, cloud, volumes):
        """Answer a search by the run's tags with these volumes, and a probe of one volume as the cloud does."""
        cloud.api["ec2"].describe_volumes.side_effect = lambda **parameters: (
            cloud.describe_volumes(**parameters) if "VolumeIds" in parameters else {"Volumes": volumes})

    def test_the_root_is_found_among_the_tagged_volumes_of_a_run(self):
        for attached in (True, False):
            with self.subTest(attached=attached):
                cloud = self.missing_root()
                self.tagged(cloud, [
                    volume(DATA[0], cloud, size=64, device="/dev/sdf" if attached else None),
                    volume(ROOT, cloud, size=16, device="/dev/sda1" if attached else None),
                    volume(DATA[1], cloud, size=64, device="/dev/sdg" if attached else None)])
                cloud.service.watchdog()
                # a volume that is not attached yet is told by its size
                self.assertEqual(cloud.state["seen"][INSTANCE]["root_volumes"], [ROOT])
                self.assertIsNone(cloud.state["close_reason"])

    def test_volumes_that_are_not_the_template_s_cannot_be_claimed(self):
        cases = dict(
            foreign=lambda cloud: [volume(ROOT, cloud, size=16, device="/dev/sda1"),
                                   volume(DATA[0], cloud, size=64, device="/dev/sdf", attached="i-" + "9" * 17)],
            misplaced=lambda cloud: [volume(ROOT, cloud, size=16, device="/dev/sda1"),
                                     volume(DATA[0], cloud, size=64, device="/dev/sda1")],
            # a volume of the root's size on a data device is no root, and a third data volume is nobody's
            swapped=lambda cloud: [volume(ROOT, cloud, size=16, device="/dev/sdf")],
            many=lambda cloud: [volume(ROOT, cloud, size=16, device="/dev/sda1"),
                                *(volume("vol-" + str(index) * 17, cloud, size=64) for index in (5, 6, 7))],
            two_roots=lambda cloud: [volume(ROOT, cloud, size=16), volume(DATA[0], cloud, size=16)],
            other_size=lambda cloud: [volume(ROOT, cloud, size=16, device="/dev/sda1"),
                                      volume(DATA[0], cloud, size=100, device="/dev/sdf")])
        for name, volumes in cases.items():
            with self.subTest(case=name):
                cloud = self.missing_root()
                self.tagged(cloud, volumes(cloud))
                with self.assertRaises(ValueError):
                    cloud.service.watchdog()
                self.assertFalse(cloud.state["worker_published"])
                self.assertIsNone(cloud.state["cleanup"])

    def test_a_volume_under_other_tags_is_not_the_run_s(self):
        # the search asks by the tags of the attempt, and what answers is believed by its own tags alone
        changes = dict(another_run=lambda tags: tags.update({durable.TAG_RUN: "4321-1"}),
                       another_attempt=lambda tags: tags.update({durable.TAG_ATTEMPT: "another"}),
                       another_namespace=lambda tags: tags.update({durable.TAG_NAMESPACE: "another"}),
                       no_deadline=lambda tags: tags.pop(durable.TAG_DEADLINE))

        def other(found, change):
            tags = {tag["Key"]: tag["Value"] for tag in found["Tags"]}
            change(tags)
            return dict(found, Tags=[dict(Key=key, Value=value) for key, value in tags.items()])

        for name, change in changes.items():
            with self.subTest(case=name, found="as the root"):
                cloud = self.missing_root()
                self.tagged(cloud, [other(volume(ROOT, cloud, size=16, device="/dev/sda1"), change)])
                with self.assertRaisesRegex(ValueError, "worker volume tags differ"):
                    cloud.service.watchdog()
                self.assertEqual(cloud.state["seen"][INSTANCE]["root_volumes"], [])
            with self.subTest(case=name, found="after the run"):
                cloud = self.closed()
                self.tagged(cloud, [other(volume(DATA[0], cloud, size=64), change)])
                with self.assertRaisesRegex(ValueError, "worker volume tags differ"):
                    cloud.service.watchdog()
                self.assertIsNone(cloud.state["cleanup"])
        # as its root's are, the tags of a volume are read as they are written: once each
        cloud = self.missing_root()
        found = volume(ROOT, cloud, size=16, device="/dev/sda1")
        found["Tags"].append(dict(found["Tags"][0]))
        self.tagged(cloud, [found])
        with self.assertRaisesRegex(ValueError, "duplicate instance tags"):
            cloud.service.watchdog()

    def closed(self):
        cloud = Cloud()
        cloud.coordinator()
        cloud.service.watchdog()
        cloud.instances[0]["State"]["Name"] = "terminated"
        cloud.now = common.utc(cloud.request["outer_deadline"]) + timedelta(seconds=durable.DELIVERY_DRAIN_SECONDS)
        return cloud

    def test_a_run_is_not_clean_while_a_volume_with_its_tags_is_left(self):
        cloud = self.closed()
        # the root is gone and one of the two volumes is not
        self.tagged(cloud, [volume(DATA[1], cloud, size=64)])
        with self.assertRaisesRegex(ValueError, "worker volume remains"):
            cloud.service.watchdog()
        self.assertIsNone(cloud.state["cleanup"])
        self.assertEqual(cloud.state["phase"], "closing")
        # the search is by every tag of the attempt
        searches = [call.kwargs["Filters"] for call in cloud.api["ec2"].describe_volumes.call_args_list
                    if "Filters" in call.kwargs]
        self.assertEqual({item["Name"] for item in searches[-1]}, {"tag:" + key for key in durable.TAG_KEYS})
        self.assertEqual({item["Name"]: item["Values"] for item in searches[-1]}["tag:" + durable.TAG_RUN],
                         [cloud.request["run"]])
        # once it is gone too, the run is clean: the root by its own identity as before, and then nothing under the tags
        self.tagged(cloud, [])
        cloud.api["ec2"].describe_volumes.reset_mock()
        cloud.service.watchdog()
        self.assertEqual((cloud.state["phase"], cloud.state["cleanup"]["deleted_roots"]), ("complete", [ROOT]))
        self.assertEqual([sorted(call.kwargs) for call in cloud.api["ec2"].describe_volumes.call_args_list],
                         [["VolumeIds"], ["Filters", "MaxResults"]])
        self.assertEqual(cloud.api["ec2"].describe_volumes.call_args_list[0].kwargs, {"VolumeIds": [ROOT]})

    def test_the_search_reads_every_page_before_it_is_believed(self):
        # nothing under the tags is the proof, so a page that is not the last proves nothing
        cloud = self.closed()
        pages = {None: dict(Volumes=[], NextToken="more"), "more": dict(Volumes=[volume(DATA[0], cloud, size=64)])}
        asked = []

        def volumes(**parameters):
            if "VolumeIds" in parameters:
                return cloud.describe_volumes(**parameters)
            asked.append(parameters.get("NextToken"))
            return pages[parameters.get("NextToken")]

        cloud.api["ec2"].describe_volumes.side_effect = volumes
        with self.assertRaisesRegex(ValueError, "worker volume remains"):
            cloud.service.watchdog()
        self.assertEqual(asked, [None, "more"])
        self.assertIsNone(cloud.state["cleanup"])
        # and a search without an end is none: it is given up, and the lease waits
        del asked[:]
        pages.update({None: dict(Volumes=[], NextToken="more"), "more": dict(Volumes=[], NextToken="more")})
        with self.assertRaisesRegex(ValueError, "worker volume inventory pagination exceeds bound"):
            cloud.service.watchdog()
        self.assertEqual(asked, [None, *["more"] * 9])
        self.assertIsNone(cloud.state["cleanup"])
        self.assertEqual(cloud.state["phase"], "closing")

    def test_a_launch_that_was_rejected_is_clean_once_nothing_carries_its_tags(self):
        # no instance was seen, so there is no root to prove gone: the attempt still had tags to look under
        cloud = Cloud()
        cloud.launch_error = ApiError("InsufficientInstanceCapacity")
        cloud.coordinator()
        cloud.now = common.utc(cloud.request["outer_deadline"]) + timedelta(seconds=durable.DELIVERY_DRAIN_SECONDS)
        self.assertEqual((cloud.state["known_instance_ids"], cloud.state["seen"]), ([], {}))
        tags = durable.volume_tags(cloud.request, cloud.state["attempt"])
        left = dict(VolumeId=DATA[0], Size=64, Attachments=[], Tags=[dict(Key=key, Value=value)
                                                                    for key, value in tags.items()])
        self.tagged(cloud, [left])
        with self.assertRaisesRegex(ValueError, "worker volume remains"):
            cloud.service.watchdog()
        self.assertIsNone(cloud.state["cleanup"])
        self.tagged(cloud, [])
        cloud.api["ec2"].describe_volumes.reset_mock()
        cloud.service.watchdog()
        self.assertEqual((cloud.state["phase"], cloud.state["cleanup"]["deleted_roots"]), ("complete", []))
        # one search, by the tags of the attempt that was rejected
        [search] = cloud.api["ec2"].describe_volumes.call_args_list
        self.assertEqual({item["Name"]: item["Values"] for item in search.kwargs["Filters"]},
                         {"tag:" + key: [value] for key, value in tags.items()})

    def test_a_search_that_cannot_be_read_holds_the_lease(self):
        cloud = self.closed()

        def volumes(**parameters):
            if "Filters" in parameters:
                raise ApiError("ThrottlingException", status=400)
            return cloud.describe_volumes(**parameters)

        cloud.api["ec2"].describe_volumes.side_effect = volumes
        self.assertEqual(cloud.service.watchdog()["state"], "deferred")
        self.assertIsNone(cloud.state["cleanup"])

    def test_a_lease_that_never_launched_has_no_volume_to_look_for(self):
        cloud = Cloud()
        state = cloud.service.load()[0]
        self.assertIsNone(state["attempt"])
        self.assertEqual(cloud.service.root_cleanup(state), [])
        self.assertFalse(cloud.api["ec2"].describe_volumes.called)


if __name__ == "__main__":
    unittest.main()
