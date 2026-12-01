package csi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"k8s.io/apimachinery/pkg/runtime"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/longhorn/longhorn-manager/types"

	longhornclient "github.com/longhorn/longhorn-manager/client"
	longhorn "github.com/longhorn/longhorn-manager/k8s/pkg/apis/longhorn/v1beta2"
	lhfake "github.com/longhorn/longhorn-manager/k8s/pkg/client/clientset/versioned/fake" // nolint: staticcheck
)

const testNamespace = "longhorn-system-test"

func newTestControllerServer(t *testing.T, objs ...runtime.Object) *ControllerServer {
	t.Helper()
	return &ControllerServer{
		log:         logrus.StandardLogger().WithField("component", "test"),
		lhClient:    lhfake.NewSimpleClientset(objs...), // nolint: staticcheck
		lhNamespace: testNamespace,
	}
}

func TestControllerRequestLogsStripSecrets(t *testing.T) {
	const secret = "sentinel-csi-secret-value"

	for _, tc := range []struct {
		name string
		call func(*ControllerServer)
	}{
		{
			name: "CreateVolume",
			call: func(cs *ControllerServer) {
				_, _ = cs.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
					Secrets: map[string]string{"secret": secret},
				})
			},
		},
		{
			name: "DeleteVolume",
			call: func(cs *ControllerServer) {
				_, _ = cs.DeleteVolume(context.Background(), &csi.DeleteVolumeRequest{
					Secrets: map[string]string{"secret": secret},
				})
			},
		},
		{
			name: "ControllerPublishVolume",
			call: func(cs *ControllerServer) {
				_, _ = cs.ControllerPublishVolume(context.Background(), &csi.ControllerPublishVolumeRequest{
					Secrets: map[string]string{"secret": secret},
				})
			},
		},
		{
			name: "ControllerUnpublishVolume",
			call: func(cs *ControllerServer) {
				_, _ = cs.ControllerUnpublishVolume(context.Background(), &csi.ControllerUnpublishVolumeRequest{
					Secrets: map[string]string{"secret": secret},
				})
			},
		},
		{
			name: "CreateSnapshot",
			call: func(cs *ControllerServer) {
				_, _ = cs.CreateSnapshot(context.Background(), &csi.CreateSnapshotRequest{
					Secrets: map[string]string{"secret": secret},
				})
			},
		},
		{
			name: "ControllerExpandVolume",
			call: func(cs *ControllerServer) {
				_, _ = cs.ControllerExpandVolume(context.Background(), &csi.ControllerExpandVolumeRequest{
					Secrets: map[string]string{"secret": secret},
				})
			},
		},
		{
			name: "ControllerModifyVolume",
			call: func(cs *ControllerServer) {
				_, _ = cs.ControllerModifyVolume(context.Background(), &csi.ControllerModifyVolumeRequest{
					Secrets: map[string]string{"secret": secret},
				})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			logger := logrus.New()
			logger.SetOutput(&output)
			cs := &ControllerServer{
				log: logger.WithField("component", "test"),
			}

			tc.call(cs)

			logOutput := output.String()
			if strings.Contains(logOutput, secret) {
				t.Fatalf("request log contains secret value: %s", logOutput)
			}
			if !strings.Contains(logOutput, tc.name+" is called with req") {
				t.Fatalf("request log is missing method context: %s", logOutput)
			}
		})
	}
}

type disk struct {
	spec   longhorn.DiskSpec
	status longhorn.DiskStatus
}

func TestGetCapacity(t *testing.T) {
	for _, test := range []struct {
		testName                            string
		node                                *longhorn.Node
		skipNodeCreation                    bool
		skipNodeSettingCreation             bool
		skipDiskSettingCreation             bool
		skipOverProvisioningSettingCreation bool
		overProvisioningPercentage          string
		dataEngine                          string
		diskSelector                        string
		nodeSelector                        string
		maximumVolumeSize                   int64
		disks                               []*disk
		err                                 error
	}{
		{
			testName:                   "Node not found",
			skipNodeCreation:           true,
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			err:                        status.Errorf(codes.NotFound, "node node-0 not found"),
		},
		{
			testName:                "Node setting not found",
			skipNodeSettingCreation: true,
			node:                    newNode("node-0", "storage", "", true, true, true, false),
			err:                     status.Errorf(codes.Internal, "failed to get setting allow-empty-node-selector-volume: settings.longhorn.io \"allow-empty-node-selector-volume\" not found"),
		},
		{
			testName:                "Disk setting not found",
			skipDiskSettingCreation: true,
			node:                    newNode("node-0", "storage", "", true, true, true, false),
			err:                     status.Errorf(codes.Internal, "failed to get setting allow-empty-disk-selector-volume: settings.longhorn.io \"allow-empty-disk-selector-volume\" not found"),
		},
		{
			testName:                            "Over-provisioning setting not found",
			skipOverProvisioningSettingCreation: true,
			node:                                newNode("node-0", "storage", "", true, true, true, false),
			err:                                 status.Errorf(codes.Internal, "failed to get setting storage-over-provisioning-percentage: settings.longhorn.io \"storage-over-provisioning-percentage\" not found"),
		},
		{
			testName:                   "Invalid over-provisioning setting value",
			overProvisioningPercentage: "xyz",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			err:                        status.Errorf(codes.Internal, "failed to get setting storage-over-provisioning-percentage: strconv.ParseInt: parsing \"xyz\": invalid syntax"),
		},
		{
			testName:                   "Unknown data engine type",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v5",
			maximumVolumeSize:          0,
		},
		{
			testName:                   "v1 engine with no disks",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v1",
			maximumVolumeSize:          0,
		},
		{
			testName:                   "v2 engine with no disks",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v2",
			maximumVolumeSize:          0,
		},
		{
			testName:                   "Node condition is not ready",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", false, true, true, false),
			dataEngine:                 "v1",
			disks:                      []*disk{newDisk(1450, 300, 0, "ssd", false, true, true, false), newDisk(1000, 500, 0, "", false, true, true, false)},
			maximumVolumeSize:          0,
		},
		{
			testName:                   "Node condition is not schedulable",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, false, true, false),
			dataEngine:                 "v1",
			disks:                      []*disk{newDisk(1450, 300, 0, "ssd", false, true, true, false), newDisk(1000, 500, 0, "", false, true, true, false)},
			maximumVolumeSize:          0,
		},
		{
			testName:                   "Scheduling not allowed on a node",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, false, false),
			dataEngine:                 "v1",
			disks:                      []*disk{newDisk(1450, 300, 0, "ssd", false, true, true, false), newDisk(1000, 500, 0, "", false, true, true, false)},
			maximumVolumeSize:          0,
		},
		{
			testName:                   "Node eviction is requested",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, true),
			dataEngine:                 "v1",
			disks:                      []*disk{newDisk(1450, 300, 0, "ssd", false, true, true, false), newDisk(1000, 500, 0, "", false, true, true, false)},
			maximumVolumeSize:          0,
		},
		{
			testName:                   "Node tags don't match node selector",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "large,fast,linux", "", true, true, true, false),
			nodeSelector:               "fast,storage",
			dataEngine:                 "v1",
			disks:                      []*disk{newDisk(1450, 300, 0, "ssd", false, true, true, false), newDisk(1000, 500, 0, "", false, true, true, false)},
			maximumVolumeSize:          0,
		},
		{
			testName:                   "Must default to v1 engine when dataEngine key is missing",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			disks:                      []*disk{newDisk(1450, 300, 0, "ssd", false, true, true, false), newDisk(1000, 500, 0, "", false, true, true, false), newDisk(2000, 100, 0, "", true, true, true, false)},
			maximumVolumeSize:          1150,
		},
		{
			testName:                   "v1 engine with two valid disks",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage,large,fast,linux", "", true, true, true, false),
			nodeSelector:               "fast,storage",
			dataEngine:                 "v1",
			disks:                      []*disk{newDisk(1450, 300, 0, "ssd", false, true, true, false), newDisk(1000, 500, 0, "", false, true, true, false)},
			maximumVolumeSize:          1150,
		},
		{
			testName:                   "v1 engine with two valid disks and one with mismatched engine type",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v1",
			maximumVolumeSize:          1150,
			disks:                      []*disk{newDisk(1450, 300, 0, "ssd", false, true, true, false), newDisk(1000, 500, 0, "", false, true, true, false), newDisk(2000, 100, 0, "", true, true, true, false)},
		},
		{
			testName:                   "v2 engine with two valid disks and one with mismatched engine type",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v2",
			maximumVolumeSize:          1650,
			disks:                      []*disk{newDisk(1950, 300, 0, "", true, true, true, false), newDisk(1500, 500, 0, "", true, true, true, false), newDisk(2000, 100, 0, "", false, true, true, false)},
		},
		{
			testName:                   "v2 engine with one valid disk and two with unmatched tags",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v2",
			diskSelector:               "ssd,fast",
			maximumVolumeSize:          1000,
			disks:                      []*disk{newDisk(1100, 100, 0, "fast,nvmf,ssd,hot", true, true, true, false), newDisk(2500, 500, 0, "ssd,slow,green", true, true, true, false), newDisk(2000, 100, 0, "hdd,fast", true, true, true, false)},
		},
		{
			testName:                   "v2 engine with one valid disk and one with unhealthy condition",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v2",
			maximumVolumeSize:          400,
			disks:                      []*disk{newDisk(1100, 100, 0, "ssd", true, false, true, false), newDisk(500, 100, 0, "hdd", true, true, true, false)},
		},
		{
			testName:                   "v2 engine with one valid disk and one with scheduling disabled",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v2",
			maximumVolumeSize:          400,
			disks:                      []*disk{newDisk(1100, 100, 0, "ssd", true, true, false, false), newDisk(500, 100, 0, "hdd", true, true, true, false)},
		},
		{
			testName:                   "v2 engine with one valid disk and one marked for eviction",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v2",
			maximumVolumeSize:          400,
			disks:                      []*disk{newDisk(1100, 100, 0, "ssd", true, true, true, true), newDisk(500, 100, 0, "hdd", true, true, true, false)},
		},
		{
			testName:                   "v2 engine with over-provisioning set to 200",
			overProvisioningPercentage: "200",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v2",
			maximumVolumeSize:          1700,
			disks:                      []*disk{newDisk(1100, 100, 300, "ssd", true, true, true, false), newDisk(500, 100, 100, "hdd", true, true, true, false)},
		},
		{
			testName:                   "v1 engine with over-provisioning set to 400",
			overProvisioningPercentage: "400",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v1",
			maximumVolumeSize:          1500,
			disks:                      []*disk{newDisk(900, 400, 600, "ssd", false, true, true, false), newDisk(1500, 500, 2500, "hdd", false, true, true, false)},
		},
		{
			testName:                   "Capacity floors at 0 when scheduled exceeds over-provisioning limit",
			overProvisioningPercentage: "100",
			node:                       newNode("node-0", "storage", "", true, true, true, false),
			dataEngine:                 "v1",
			maximumVolumeSize:          0,
			disks:                      []*disk{newDisk(1000, 100, 1000, "", false, true, true, false)},
		},
	} {
		t.Run(test.testName, func(t *testing.T) {
			var objs []runtime.Object
			if !test.skipNodeCreation {
				addDisksToNode(test.node, test.disks)
				objs = append(objs, test.node)
			}
			if !test.skipNodeSettingCreation {
				objs = append(objs, newSetting(string(types.SettingNameAllowEmptyNodeSelectorVolume), "true"))
			}
			if !test.skipDiskSettingCreation {
				objs = append(objs, newSetting(string(types.SettingNameAllowEmptyDiskSelectorVolume), "true"))
			}
			if !test.skipOverProvisioningSettingCreation {
				objs = append(objs, newSetting(string(types.SettingNameStorageOverProvisioningPercentage), test.overProvisioningPercentage))
			}
			cs := newTestControllerServer(t, objs...)

			req := &csi.GetCapacityRequest{
				AccessibleTopology: &csi.Topology{
					Segments: map[string]string{
						corev1.LabelHostname: test.node.Name,
					},
				},
				Parameters: map[string]string{},
			}
			if test.dataEngine != "" {
				req.Parameters["dataEngine"] = test.dataEngine
			}
			req.Parameters["diskSelector"] = test.diskSelector
			req.Parameters["nodeSelector"] = test.nodeSelector
			res, err := cs.GetCapacity(context.TODO(), req)

			expectedStatus := status.Convert(test.err)
			actualStatus := status.Convert(err)
			if expectedStatus.Code() != actualStatus.Code() {
				t.Errorf("expected error code: %v, but got: %v", expectedStatus.Code(), actualStatus.Code())
			} else if expectedStatus.Message() != actualStatus.Message() {
				t.Errorf("expected error message: '%s', but got: '%s'", expectedStatus.Message(), actualStatus.Message())
			}
			if res != nil && res.MaximumVolumeSize.Value != test.maximumVolumeSize {
				t.Errorf("expected maximum volume size: %d, but got: %d", test.maximumVolumeSize, res.MaximumVolumeSize.Value)
			}
		})
	}
}

func TestIsBackupTargetUnavailableForBackup(t *testing.T) {
	for _, tc := range []struct {
		name         string
		backupTarget *longhornclient.BackupTarget
		expected     bool
	}{
		{
			name:     "nil target",
			expected: true,
		},
		{
			name: "empty url",
			backupTarget: &longhornclient.BackupTarget{
				BackupTargetURL: "",
				Available:       true,
			},
			expected: true,
		},
		{
			name: "unavailable target",
			backupTarget: &longhornclient.BackupTarget{
				BackupTargetURL: "s3://backupbucket@us-east-1/backupstore",
				Available:       false,
			},
			expected: true,
		},
		{
			name: "configured available target",
			backupTarget: &longhornclient.BackupTarget{
				BackupTargetURL: "s3://backupbucket@us-east-1/backupstore",
				Available:       true,
			},
			expected: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			actual := isBackupTargetUnavailableForBackup(tc.backupTarget)
			if actual != tc.expected {
				t.Fatalf("expected %v, got %v", tc.expected, actual)
			}
		})
	}
}

func TestGetCapacityPerZone(t *testing.T) {
	// Zone A: 3 nodes, 2 disks each
	//   node-a0: disk0(max=2000, reserved=200, scheduled=0) + disk1(max=1000, reserved=100, scheduled=0)
	//   node-a1: disk0(max=3000, reserved=300, scheduled=500) + disk1(max=1500, reserved=150, scheduled=0)
	//   node-a2: disk0(max=1800, reserved=100, scheduled=200) + disk1(max=2200, reserved=200, scheduled=100)
	//
	// Zone B: 3 nodes, 2 disks each
	//   node-b0: disk0(max=5000, reserved=500, scheduled=1000) + disk1(max=3000, reserved=300, scheduled=0)
	//   node-b1: disk0(max=1000, reserved=100, scheduled=0) + disk1(max=800, reserved=100, scheduled=0)
	//   node-b2: disk0(max=4000, reserved=400, scheduled=2000) + disk1(max=2000, reserved=200, scheduled=500)

	zoneANodes := []*longhorn.Node{
		newNode("node-a0", "", "zone-a", true, true, true, false),
		newNode("node-a1", "", "zone-a", true, true, true, false),
		newNode("node-a2", "", "zone-a", true, true, true, false),
	}
	zoneADisks := [][]*disk{
		{newDisk(2000, 200, 0, "", false, true, true, false), newDisk(1000, 100, 0, "", false, true, true, false)},
		{newDisk(3000, 300, 500, "", false, true, true, false), newDisk(1500, 150, 0, "", false, true, true, false)},
		{newDisk(1800, 100, 200, "", false, true, true, false), newDisk(2200, 200, 100, "", false, true, true, false)},
	}

	zoneBNodes := []*longhorn.Node{
		newNode("node-b0", "", "zone-b", true, true, true, false),
		newNode("node-b1", "", "zone-b", true, true, true, false),
		newNode("node-b2", "", "zone-b", true, true, true, false),
	}
	zoneBDisks := [][]*disk{
		{newDisk(5000, 500, 1000, "", false, true, true, false), newDisk(3000, 300, 0, "", false, true, true, false)},
		{newDisk(1000, 100, 0, "", false, true, true, false), newDisk(800, 100, 0, "", false, true, true, false)},
		{newDisk(4000, 400, 2000, "", false, true, true, false), newDisk(2000, 200, 500, "", false, true, true, false)},
	}

	// Per-node available capacity (over-provisioning=100%):
	//   schedulable per disk = (max - reserved) * 100/100 - scheduled
	//
	// Zone A:
	//   node-a0: (2000-200)-0=1800, (1000-100)-0=900     → available=2700, maxVol=1800
	//   node-a1: (3000-300)-500=2200, (1500-150)-0=1350   → available=3550, maxVol=2200
	//   node-a2: (1800-100)-200=1500, (2200-200)-100=1900 → available=3400, maxVol=1900
	//   Zone total: available=9650, maxVol=max(1800,2200,1900)=2200
	//
	// Zone B:
	//   node-b0: (5000-500)-1000=3500, (3000-300)-0=2700   → available=6200, maxVol=3500
	//   node-b1: (1000-100)-0=900, (800-100)-0=700         → available=1600, maxVol=900
	//   node-b2: (4000-400)-2000=1600, (2000-200)-500=1300 → available=2900, maxVol=1600
	//   Zone total: available=10700, maxVol=max(3500,900,1600)=3500

	allNodes := append(zoneANodes, zoneBNodes...)
	allDisks := append(zoneADisks, zoneBDisks...)
	var objs []runtime.Object
	for i, node := range allNodes {
		addDisksToNode(node, allDisks[i])
		objs = append(objs, node)
	}
	objs = append(objs,
		newSetting(string(types.SettingNameAllowEmptyNodeSelectorVolume), "true"),
		newSetting(string(types.SettingNameAllowEmptyDiskSelectorVolume), "true"),
		newSetting(string(types.SettingNameStorageOverProvisioningPercentage), "100"),
	)
	cs := newTestControllerServer(t, objs...)

	for _, tc := range []struct {
		zone              string
		expectedAvailable int64
		expectedMaxVol    int64
	}{
		{zone: "zone-a", expectedAvailable: 9650, expectedMaxVol: 2200},
		{zone: "zone-b", expectedAvailable: 10700, expectedMaxVol: 3500},
	} {
		t.Run(tc.zone, func(t *testing.T) {
			req := &csi.GetCapacityRequest{
				AccessibleTopology: &csi.Topology{
					Segments: map[string]string{
						corev1.LabelTopologyZone: tc.zone,
					},
				},
				Parameters: map[string]string{
					"storageCapacityMode": "zone",
				},
			}
			res, err := cs.GetCapacity(context.TODO(), req)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if res.AvailableCapacity != tc.expectedAvailable {
				t.Errorf("expected available capacity %d, got %d", tc.expectedAvailable, res.AvailableCapacity)
			}
			if res.MaximumVolumeSize.Value != tc.expectedMaxVol {
				t.Errorf("expected maximum volume size %d, got %d", tc.expectedMaxVol, res.MaximumVolumeSize.Value)
			}
		})
	}
}

func newDisk(storageMaximum, storageReserved, storageScheduled int64, tags string, isBlockType, isCondOk, allowScheduling, evictionRequested bool) *disk {
	disk := &disk{
		spec: longhorn.DiskSpec{
			StorageReserved:   storageReserved,
			Tags:              strings.Split(tags, ","),
			AllowScheduling:   allowScheduling,
			EvictionRequested: evictionRequested,
		},
		status: longhorn.DiskStatus{
			StorageMaximum:   storageMaximum,
			StorageScheduled: storageScheduled,
			Type:             longhorn.DiskTypeFilesystem,
		},
	}
	if isBlockType {
		disk.status.Type = longhorn.DiskTypeBlock
	}
	if isCondOk {
		disk.status.Conditions = []longhorn.Condition{{Type: longhorn.DiskConditionTypeSchedulable, Status: longhorn.ConditionStatusTrue}}
	}
	return disk
}

func newNode(name, tags, zone string, isCondReady, isCondSchedulable, allowScheduling, evictionRequested bool) *longhorn.Node {
	node := &longhorn.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: testNamespace,
		},
		Spec: longhorn.NodeSpec{
			Disks:             map[string]longhorn.DiskSpec{},
			Tags:              strings.Split(tags, ","),
			AllowScheduling:   allowScheduling,
			EvictionRequested: evictionRequested,
		},
		Status: longhorn.NodeStatus{
			DiskStatus: map[string]*longhorn.DiskStatus{},
			Zone:       zone,
		},
	}
	if isCondReady {
		node.Status.Conditions = append(node.Status.Conditions, longhorn.Condition{Type: longhorn.NodeConditionTypeReady, Status: longhorn.ConditionStatusTrue})
	}
	if isCondSchedulable {
		node.Status.Conditions = append(node.Status.Conditions, longhorn.Condition{Type: longhorn.NodeConditionTypeSchedulable, Status: longhorn.ConditionStatusTrue})
	}
	return node
}

func addDisksToNode(node *longhorn.Node, disks []*disk) {
	for i, disk := range disks {
		name := fmt.Sprintf("disk-%d", i)
		node.Spec.Disks[name] = disk.spec
		node.Status.DiskStatus[name] = &disk.status
	}
}

func newSetting(name, value string) *longhorn.Setting {
	return &longhorn.Setting{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: testNamespace,
		},
		Value: value,
	}
}

func TestGetAccessibleTopologyFromRequirements(t *testing.T) {

	for _, test := range []struct {
		testName            string
		allowedTopologyKeys string
		skipSettingCreation bool
		accessibilityReqs   *csi.TopologyRequirement
		expectedTopology    []*csi.Topology
	}{
		{
			testName:          "Nil accessibility requirements",
			accessibilityReqs: nil,
			expectedTopology:  nil,
		},
		{
			testName:            "Empty setting filters all keys",
			allowedTopologyKeys: "",
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":        "node1",
						"topology.kubernetes.io/zone":   "us-east-1a",
						"topology.kubernetes.io/region": "us-east-1",
					}},
				},
			},
			expectedTopology: nil,
		},
		{
			testName:            "Filter to zone only",
			allowedTopologyKeys: "topology.kubernetes.io/zone",
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":        "node1",
						"topology.kubernetes.io/zone":   "us-east-1a",
						"topology.kubernetes.io/region": "us-east-1",
					}},
				},
			},
			expectedTopology: []*csi.Topology{
				{Segments: map[string]string{
					"topology.kubernetes.io/zone": "us-east-1a",
				}},
			},
		},
		{
			testName:            "Filter to zone and region",
			allowedTopologyKeys: "topology.kubernetes.io/zone,topology.kubernetes.io/region",
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":        "node1",
						"topology.kubernetes.io/zone":   "us-east-1a",
						"topology.kubernetes.io/region": "us-east-1",
					}},
				},
			},
			expectedTopology: []*csi.Topology{
				{Segments: map[string]string{
					"topology.kubernetes.io/zone":   "us-east-1a",
					"topology.kubernetes.io/region": "us-east-1",
				}},
			},
		},
		{
			testName:            "No matching keys results in nil",
			allowedTopologyKeys: "nonexistent.key/something",
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname": "node1",
					}},
				},
			},
			expectedTopology: nil,
		},
		{
			testName:            "Setting CR not found - filters all keys",
			skipSettingCreation: true,
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node1",
						"topology.kubernetes.io/zone": "us-east-1a",
					}},
				},
			},
			expectedTopology: nil,
		},
		{
			testName:            "Requisite topology used when no Preferred",
			allowedTopologyKeys: "topology.kubernetes.io/zone",
			accessibilityReqs: &csi.TopologyRequirement{
				Requisite: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node1",
						"topology.kubernetes.io/zone": "us-east-1a",
					}},
				},
			},
			expectedTopology: []*csi.Topology{
				{Segments: map[string]string{
					"topology.kubernetes.io/zone": "us-east-1a",
				}},
			},
		},
		{
			testName:            "Whitespace in setting value is trimmed",
			allowedTopologyKeys: " topology.kubernetes.io/zone , topology.kubernetes.io/region ",
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":        "node1",
						"topology.kubernetes.io/zone":   "us-east-1a",
						"topology.kubernetes.io/region": "us-east-1",
					}},
				},
			},
			expectedTopology: []*csi.Topology{
				{Segments: map[string]string{
					"topology.kubernetes.io/zone":   "us-east-1a",
					"topology.kubernetes.io/region": "us-east-1",
				}},
			},
		},
		{
			testName:            "Multiple topology entries filtered independently",
			allowedTopologyKeys: "topology.kubernetes.io/zone",
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node1",
						"topology.kubernetes.io/zone": "us-east-1a",
					}},
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node2",
						"topology.kubernetes.io/zone": "us-east-1b",
					}},
				},
			},
			expectedTopology: []*csi.Topology{
				{Segments: map[string]string{
					"topology.kubernetes.io/zone": "us-east-1a",
				}},
				{Segments: map[string]string{
					"topology.kubernetes.io/zone": "us-east-1b",
				}},
			},
		},
		{
			testName:            "Duplicate topology entries with multiple allowed keys are deduplicated",
			allowedTopologyKeys: "topology.kubernetes.io/zone,topology.kubernetes.io/region",
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":        "node1",
						"topology.kubernetes.io/zone":   "us-east-1a",
						"topology.kubernetes.io/region": "us-east-1",
					}},
					{Segments: map[string]string{
						"kubernetes.io/hostname":        "node2",
						"topology.kubernetes.io/zone":   "us-east-1b",
						"topology.kubernetes.io/region": "us-east-1",
					}},
					{Segments: map[string]string{
						"kubernetes.io/hostname":        "node3",
						"topology.kubernetes.io/zone":   "us-east-1a",
						"topology.kubernetes.io/region": "us-east-1",
					}},
				},
			},
			expectedTopology: []*csi.Topology{
				{Segments: map[string]string{
					"topology.kubernetes.io/zone":   "us-east-1a",
					"topology.kubernetes.io/region": "us-east-1",
				}},
				{Segments: map[string]string{
					"topology.kubernetes.io/zone":   "us-east-1b",
					"topology.kubernetes.io/region": "us-east-1",
				}},
			},
		},
		{
			testName:            "Duplicate topology entries after filtering are deduplicated",
			allowedTopologyKeys: "topology.kubernetes.io/zone",
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node1",
						"topology.kubernetes.io/zone": "us-east-1a",
					}},
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node2",
						"topology.kubernetes.io/zone": "us-east-1b",
					}},
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node3",
						"topology.kubernetes.io/zone": "us-east-1a",
					}},
				},
			},
			expectedTopology: []*csi.Topology{
				{Segments: map[string]string{
					"topology.kubernetes.io/zone": "us-east-1a",
				}},
				{Segments: map[string]string{
					"topology.kubernetes.io/zone": "us-east-1b",
				}},
			},
		},
	} {
		t.Run(test.testName, func(t *testing.T) {
			var objs []runtime.Object
			if !test.skipSettingCreation {
				objs = append(objs, newSetting(string(types.SettingNameCSIAllowedTopologyKeys), test.allowedTopologyKeys))
			}
			cs := newTestControllerServer(t, objs...)

			result := cs.getAccessibleTopologyFromRequirements(context.TODO(), test.accessibilityReqs, false)

			if len(result) != len(test.expectedTopology) {
				t.Fatalf("expected %d topology entries, got %d", len(test.expectedTopology), len(result))
			}
			for i, expected := range test.expectedTopology {
				if len(expected.Segments) != len(result[i].Segments) {
					t.Errorf("topology[%d] segments count mismatch: expected %v, got %v", i, expected.Segments, result[i].Segments)
					continue
				}
				for key, expectedVal := range expected.Segments {
					if gotVal, ok := result[i].Segments[key]; !ok || gotVal != expectedVal {
						t.Errorf("topology[%d] segment %q: expected %q, got %q (exists=%v)", i, key, expectedVal, gotVal, ok)
					}
				}
			}
		})
	}
}

func TestGetAccessibleTopologyStrictTopology(t *testing.T) {

	for _, test := range []struct {
		testName            string
		allowedTopologyKeys string
		strictTopology      bool
		accessibilityReqs   *csi.TopologyRequirement
		expectedTopology    []*csi.Topology
	}{
		{
			testName:            "strictTopology pins to first Preferred element",
			allowedTopologyKeys: "topology.kubernetes.io/zone",
			strictTopology:      true,
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node1",
						"topology.kubernetes.io/zone": "us-east-1a",
					}},
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node2",
						"topology.kubernetes.io/zone": "us-east-1b",
					}},
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node3",
						"topology.kubernetes.io/zone": "us-east-1c",
					}},
				},
			},
			expectedTopology: []*csi.Topology{
				{Segments: map[string]string{
					"topology.kubernetes.io/zone": "us-east-1a",
				}},
			},
		},
		{
			testName:            "strictTopology disabled returns all elements",
			allowedTopologyKeys: "topology.kubernetes.io/zone",
			strictTopology:      false,
			accessibilityReqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node1",
						"topology.kubernetes.io/zone": "us-east-1a",
					}},
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node2",
						"topology.kubernetes.io/zone": "us-east-1b",
					}},
				},
			},
			expectedTopology: []*csi.Topology{
				{Segments: map[string]string{
					"topology.kubernetes.io/zone": "us-east-1a",
				}},
				{Segments: map[string]string{
					"topology.kubernetes.io/zone": "us-east-1b",
				}},
			},
		},
		{
			testName:            "strictTopology with Requisite only pins to first element",
			allowedTopologyKeys: "topology.kubernetes.io/zone",
			strictTopology:      true,
			accessibilityReqs: &csi.TopologyRequirement{
				Requisite: []*csi.Topology{
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node1",
						"topology.kubernetes.io/zone": "us-east-1a",
					}},
					{Segments: map[string]string{
						"kubernetes.io/hostname":      "node2",
						"topology.kubernetes.io/zone": "us-east-1b",
					}},
				},
			},
			expectedTopology: []*csi.Topology{
				{Segments: map[string]string{
					"topology.kubernetes.io/zone": "us-east-1a",
				}},
			},
		},
		{
			testName:            "strictTopology with nil requirements",
			allowedTopologyKeys: "topology.kubernetes.io/zone",
			strictTopology:      true,
			accessibilityReqs:   nil,
			expectedTopology:    nil,
		},
	} {
		t.Run(test.testName, func(t *testing.T) {
			cs := newTestControllerServer(t, newSetting(string(types.SettingNameCSIAllowedTopologyKeys), test.allowedTopologyKeys))

			result := cs.getAccessibleTopologyFromRequirements(context.TODO(), test.accessibilityReqs, test.strictTopology)

			if len(result) != len(test.expectedTopology) {
				t.Fatalf("expected %d topology entries, got %d", len(test.expectedTopology), len(result))
			}
			for i, expected := range test.expectedTopology {
				if len(expected.Segments) != len(result[i].Segments) {
					t.Errorf("topology[%d] segments count mismatch: expected %v, got %v", i, expected.Segments, result[i].Segments)
					continue
				}
				for key, expectedVal := range expected.Segments {
					if gotVal, ok := result[i].Segments[key]; !ok || gotVal != expectedVal {
						t.Errorf("topology[%d] segment %q: expected %q, got %q (exists=%v)", i, key, expectedVal, gotVal, ok)
					}
				}
			}
		})
	}
}

func TestCheckVolumeTopologyParameters(t *testing.T) {
	invalid := map[string]string{"volumeTopology": "zonal", "replicaZoneSoftAntiAffinity": "disabled"}
	if err := checkVolumeTopologyParameters(invalid); err == nil {
		t.Errorf("expected error for parameters %v", invalid)
	}

	for _, params := range []map[string]string{
		{},
		{"volumeTopology": "zonal"},
		{"volumeTopology": "zonal", "replicaZoneSoftAntiAffinity": "enabled"},
		{"volumeTopology": "regional", "replicaZoneSoftAntiAffinity": "disabled"},
		{"volumeTopology": "any", "replicaZoneSoftAntiAffinity": "disabled"},
		{"replicaZoneSoftAntiAffinity": "disabled"},
	} {
		if err := checkVolumeTopologyParameters(params); err != nil {
			t.Errorf("unexpected error for parameters %v: %v", params, err)
		}
	}
}

func TestVolumeTopologyTerms(t *testing.T) {
	zoneKey := types.KubernetesTopologyZoneLabelKey
	regionKey := types.KubernetesTopologyRegionLabelKey
	topology := []*csi.Topology{
		{Segments: map[string]string{zoneKey: "zone-a", regionKey: "region-1"}},
		{Segments: map[string]string{zoneKey: "zone-b", regionKey: "region-1"}},
		{Segments: map[string]string{"kubernetes.io/hostname": "node-1"}},
	}

	tests := []struct {
		name           string
		volumeTopology string
		topology       []*csi.Topology
		expectedTerms  []longhornclient.VolumeTopologyTerm
		expectError    bool
	}{
		{
			name:           "default (empty) stores nothing",
			volumeTopology: "",
			topology:       topology,
			expectedTerms:  nil,
		},
		{
			name:           "any stores nothing",
			volumeTopology: "any",
			topology:       topology,
			expectedTerms:  nil,
		},
		{
			name:           "zonal resolves the first entry's zone",
			volumeTopology: "zonal",
			topology:       topology,
			expectedTerms: []longhornclient.VolumeTopologyTerm{
				{Zone: "zone-a", Region: "region-1"},
			},
		},
		{
			name:           "regional resolves the first entry's region",
			volumeTopology: "regional",
			topology:       topology,
			expectedTerms: []longhornclient.VolumeTopologyTerm{
				{Region: "region-1"},
			},
		},
		{
			name:           "zonal with no topology stores nothing",
			volumeTopology: "zonal",
			topology:       nil,
			expectedTerms:  nil,
		},
		{
			name:           "zonal with no failure-domain labels stores nothing",
			volumeTopology: "zonal",
			topology:       []*csi.Topology{{Segments: map[string]string{"kubernetes.io/hostname": "node-1"}}},
			expectedTerms:  nil,
		},
		{
			// Without a zone, storing the region would silently turn a zonal
			// volume into a regional one; it must degenerate instead.
			name:           "zonal with a region but no zone stores nothing",
			volumeTopology: "zonal",
			topology:       []*csi.Topology{{Segments: map[string]string{regionKey: "region-1"}}},
			expectedTerms:  nil,
		},
		{
			name:           "regional with a zone but no region stores nothing",
			volumeTopology: "regional",
			topology:       []*csi.Topology{{Segments: map[string]string{zoneKey: "zone-a"}}},
			expectedTerms:  nil,
		},
		{
			name:           "invalid value is rejected",
			volumeTopology: "cross-zone",
			topology:       topology,
			expectError:    true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			terms, err := volumeTopologyTerms(test.topology, test.volumeTopology)
			if test.expectError {
				if err == nil {
					t.Errorf("expected error, got terms %+v", terms)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(terms) != len(test.expectedTerms) {
				t.Fatalf("terms count mismatch: expected %+v, got %+v", test.expectedTerms, terms)
			}
			for i, expected := range test.expectedTerms {
				if terms[i].Zone != expected.Zone || terms[i].Region != expected.Region {
					t.Errorf("terms[%d]: expected %+v, got %+v", i, expected, terms[i])
				}
			}
		})
	}
}

func TestTermsToCSITopology(t *testing.T) {
	zoneKey := types.KubernetesTopologyZoneLabelKey
	regionKey := types.KubernetesTopologyRegionLabelKey

	topologies := termsToCSITopology([]longhornclient.VolumeTopologyTerm{{Zone: "zone-a", Region: "region-1"}})
	if len(topologies) != 1 {
		t.Fatalf("expected 1 topology entry, got %+v", topologies)
	}
	if topologies[0].Segments[zoneKey] != "zone-a" || topologies[0].Segments[regionKey] != "region-1" {
		t.Errorf("unexpected segments: %+v", topologies[0].Segments)
	}

	topologies = termsToCSITopology([]longhornclient.VolumeTopologyTerm{{Region: "region-1"}})
	if len(topologies) != 1 || len(topologies[0].Segments) != 1 || topologies[0].Segments[regionKey] != "region-1" {
		t.Errorf("expected region-only entry, got %+v", topologies)
	}

	if topologies = termsToCSITopology(nil); len(topologies) != 0 {
		t.Errorf("expected no entries for nil terms, got %+v", topologies)
	}
}

func TestRequirementsHaveTopologyKey(t *testing.T) {
	zoneKey := types.KubernetesTopologyZoneLabelKey
	regionKey := types.KubernetesTopologyRegionLabelKey
	hostnameKey := corev1.LabelHostname

	testCases := map[string]struct {
		reqs     *csi.TopologyRequirement
		key      string
		expected bool
	}{
		"no requirement": {
			reqs: nil, key: zoneKey, expected: false,
		},
		"key in preferred": {
			reqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{{Segments: map[string]string{hostnameKey: "node-1", zoneKey: "zone-a"}}},
			},
			key: zoneKey, expected: true,
		},
		"key only in requisite": {
			reqs: &csi.TopologyRequirement{
				Requisite: []*csi.Topology{{Segments: map[string]string{zoneKey: "zone-a"}}},
			},
			key: zoneKey, expected: true,
		},
		"key in a later entry": {
			reqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{
					{Segments: map[string]string{hostnameKey: "node-1"}},
					{Segments: map[string]string{zoneKey: "zone-b"}},
				},
			},
			key: zoneKey, expected: true,
		},
		"nodes report no region": {
			reqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{{Segments: map[string]string{hostnameKey: "node-1", zoneKey: "zone-a"}}},
			},
			key: regionKey, expected: false,
		},
		"empty value does not count": {
			reqs: &csi.TopologyRequirement{
				Preferred: []*csi.Topology{{Segments: map[string]string{zoneKey: ""}}},
			},
			key: zoneKey, expected: false,
		},
	}

	for name, tc := range testCases {
		if got := requirementsHaveTopologyKey(tc.reqs, tc.key); got != tc.expected {
			t.Errorf("case %q: requirementsHaveTopologyKey() = %v, expected %v", name, got, tc.expected)
		}
	}
}

func TestVolumeStatePollInterval(t *testing.T) {
	testCases := map[string]struct {
		elapsed  time.Duration
		expected time.Duration
	}{
		"first check":          {elapsed: 0, expected: tickAttachDetachFast},
		"within the first 5 s": {elapsed: 4500 * time.Millisecond, expected: tickAttachDetachFast},
		"at 5 s":               {elapsed: durationAttachDetachFast, expected: tickAttachDetach},
		"long-running wait":    {elapsed: time.Minute, expected: tickAttachDetach},
	}

	for name, tc := range testCases {
		if got := volumeStatePollInterval(tc.elapsed); got != tc.expected {
			t.Errorf("case %q: volumeStatePollInterval(%v) = %v, expected %v", name, tc.elapsed, got, tc.expected)
		}
	}

	// replay the schedule of waitForVolumeState: no check right away, every 500 ms up to 5 s, every 2 s after that
	expected := []time.Duration{}
	for elapsed := 500 * time.Millisecond; elapsed <= 5*time.Second; elapsed += 500 * time.Millisecond {
		expected = append(expected, elapsed)
	}
	expected = append(expected, 7*time.Second, 9*time.Second)
	var checks []time.Duration
	for elapsed := volumeStatePollInterval(0); elapsed <= 9*time.Second && len(checks) <= len(expected); elapsed += volumeStatePollInterval(elapsed) {
		checks = append(checks, elapsed)
	}
	if fmt.Sprint(checks) != fmt.Sprint(expected) {
		t.Errorf("checks at %v, expected %v", checks, expected)
	}
}

func TestModifiableVolumeParamTablesInSync(t *testing.T) {
	for key, isImmutable := range modifiableVolumeParams {
		if isImmutable {
			assert.NotContains(t, modifiableVolumeParamGetters, key, "immutable key %s has a getter", key)
			assert.NotContains(t, modifiableVolumeParamActions, key, "immutable key %s has an action", key)
			continue
		}
		assert.Contains(t, modifiableVolumeParamGetters, key, "mutable key %s has no getter", key)
		assert.Contains(t, modifiableVolumeParamActions, key, "mutable key %s has no action", key)
	}
	for key := range modifiableVolumeParamGetters {
		assert.Contains(t, modifiableVolumeParams, key, "getter for unknown key %s", key)
	}
	for key := range modifiableVolumeParamActions {
		assert.Contains(t, modifiableVolumeParams, key, "action for unknown key %s", key)
	}
}

func TestModifiableVolumeParamGettersMatchParser(t *testing.T) {
	samples := map[string]string{
		"numberOfReplicas":            "2",
		"dataLocality":                string(longhorn.DataLocalityBestEffort),
		"replicaAutoBalance":          string(longhorn.ReplicaAutoBalanceLeastEffort),
		"replicaSoftAntiAffinity":     string(longhorn.ReplicaSoftAntiAffinityEnabled),
		"replicaZoneSoftAntiAffinity": string(longhorn.ReplicaZoneSoftAntiAffinityEnabled),
		"replicaDiskSoftAntiAffinity": string(longhorn.ReplicaDiskSoftAntiAffinityEnabled),
		"unmapMarkSnapChainRemoved":   string(longhorn.UnmapMarkSnapChainRemovedEnabled),
		"freezeFilesystemForSnapshot": string(longhorn.FreezeFilesystemForSnapshotEnabled),
		"backupTargetName":            "default",
		"ublkQueueDepth":              "64",
		"ublkNumberOfQueue":           "2",
	}

	for key, get := range modifiableVolumeParamGetters {
		t.Run(key, func(t *testing.T) {
			raw, ok := samples[key]
			require.True(t, ok, "add a sample value for %s", key)

			parsed, err := getVolumeOptions("test-vol", map[string]string{key: raw})
			require.NoError(t, err)
			assert.Equal(t, raw, get(parsed))
		})
	}
}

func TestValidateVolumeModification(t *testing.T) {
	v1Volume := func(replicas int64, locality string) *longhornclient.Volume {
		return &longhornclient.Volume{
			NumberOfReplicas: replicas,
			DataLocality:     locality,
			DataEngine:       string(longhorn.DataEngineTypeV1),
		}
	}
	v2UblkVolume := &longhornclient.Volume{
		NumberOfReplicas: 3,
		DataEngine:       string(longhorn.DataEngineTypeV2),
		Frontend:         string(longhorn.VolumeFrontendUblk),
	}
	strictLocal := string(longhorn.DataLocalityStrictLocal)
	bestEffort := string(longhorn.DataLocalityBestEffort)

	tests := map[string]struct {
		volume  *longhornclient.Volume
		parsed  *longhornclient.Volume
		changed map[string]string
		wantErr bool
	}{
		"replica count change only": {
			volume:  v1Volume(3, bestEffort),
			parsed:  &longhornclient.Volume{NumberOfReplicas: 2},
			changed: map[string]string{"numberOfReplicas": "2"},
		},
		"strict-local with 1 replica": {
			volume:  v1Volume(3, bestEffort),
			parsed:  &longhornclient.Volume{NumberOfReplicas: 1, DataLocality: strictLocal},
			changed: map[string]string{"numberOfReplicas": "1", "dataLocality": strictLocal},
		},
		"strict-local while volume keeps 3 replicas": {
			volume:  v1Volume(3, bestEffort),
			parsed:  &longhornclient.Volume{DataLocality: strictLocal},
			changed: map[string]string{"dataLocality": strictLocal},
			wantErr: true,
		},
		"more replicas on a strict-local volume": {
			volume:  v1Volume(1, strictLocal),
			parsed:  &longhornclient.Volume{NumberOfReplicas: 3},
			changed: map[string]string{"numberOfReplicas": "3"},
			wantErr: true,
		},
		"leave strict-local and add replicas": {
			volume:  v1Volume(1, strictLocal),
			parsed:  &longhornclient.Volume{NumberOfReplicas: 3, DataLocality: bestEffort},
			changed: map[string]string{"numberOfReplicas": "3", "dataLocality": bestEffort},
		},
		"ublk on v2 ublk volume": {
			volume:  v2UblkVolume,
			parsed:  &longhornclient.Volume{UblkQueueDepth: 64, UblkNumberOfQueue: 2},
			changed: map[string]string{"ublkQueueDepth": "64", "ublkNumberOfQueue": "2"},
		},
		"ublk on v1 volume": {
			volume:  v1Volume(3, bestEffort),
			parsed:  &longhornclient.Volume{UblkQueueDepth: 64},
			changed: map[string]string{"ublkQueueDepth": "64"},
			wantErr: true,
		},
		"ublk queue depth too small": {
			volume:  v2UblkVolume,
			parsed:  &longhornclient.Volume{UblkQueueDepth: 16},
			changed: map[string]string{"ublkQueueDepth": "16"},
			wantErr: true,
		},
		"ublk queue depth 0 means unspecified": {
			volume:  v2UblkVolume,
			parsed:  &longhornclient.Volume{UblkQueueDepth: 0},
			changed: map[string]string{"ublkQueueDepth": "0"},
		},
		"ublk number of queues negative": {
			volume:  v2UblkVolume,
			parsed:  &longhornclient.Volume{UblkNumberOfQueue: -1},
			changed: map[string]string{"ublkNumberOfQueue": "-1"},
			wantErr: true,
		},
		"unmap enabled on v1 volume": {
			volume:  v1Volume(3, bestEffort),
			parsed:  &longhornclient.Volume{UnmapMarkSnapChainRemoved: string(longhorn.UnmapMarkSnapChainRemovedEnabled)},
			changed: map[string]string{"unmapMarkSnapChainRemoved": string(longhorn.UnmapMarkSnapChainRemovedEnabled)},
		},
		"unmap enabled on v2 volume": {
			volume:  v2UblkVolume,
			parsed:  &longhornclient.Volume{UnmapMarkSnapChainRemoved: string(longhorn.UnmapMarkSnapChainRemovedEnabled)},
			changed: map[string]string{"unmapMarkSnapChainRemoved": string(longhorn.UnmapMarkSnapChainRemovedEnabled)},
			wantErr: true,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := validateVolumeModification(tc.volume, tc.parsed, tc.changed)
			if tc.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestVolumeModificationOrder(t *testing.T) {
	strictLocal := string(longhorn.DataLocalityStrictLocal)
	bestEffort := string(longhorn.DataLocalityBestEffort)

	tests := map[string]struct {
		currentLocality string
		changed         map[string]string
		want            []string
	}{
		"single key": {
			currentLocality: bestEffort,
			changed:         map[string]string{"numberOfReplicas": "2"},
			want:            []string{"numberOfReplicas"},
		},
		"unrelated keys are sorted": {
			currentLocality: bestEffort,
			changed: map[string]string{
				"replicaSoftAntiAffinity": "enabled",
				"backupTargetName":        "default",
				"dataLocality":            "disabled",
			},
			want: []string{"backupTargetName", "dataLocality", "replicaSoftAntiAffinity"},
		},
		"locality and replicas without strict-local keep sorted order": {
			currentLocality: bestEffort,
			changed:         map[string]string{"numberOfReplicas": "2", "dataLocality": "disabled"},
			want:            []string{"dataLocality", "numberOfReplicas"},
		},
		"switch to strict-local lowers replicas first": {
			currentLocality: bestEffort,
			changed: map[string]string{
				"numberOfReplicas":        "1",
				"dataLocality":            strictLocal,
				"replicaSoftAntiAffinity": "enabled",
			},
			want: []string{"numberOfReplicas", "dataLocality", "replicaSoftAntiAffinity"},
		},
		"leave strict-local changes locality first": {
			currentLocality: strictLocal,
			changed: map[string]string{
				"numberOfReplicas": "3",
				"dataLocality":     bestEffort,
				"backupTargetName": "default",
			},
			want: []string{"dataLocality", "backupTargetName", "numberOfReplicas"},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			volume := &longhornclient.Volume{DataLocality: tc.currentLocality}
			assert.Equal(t, tc.want, volumeModificationOrder(volume, tc.changed))
		})
	}
}

func TestControllerModifyVolumeRejectsBadRequests(t *testing.T) {
	tests := map[string]struct {
		req      *csi.ControllerModifyVolumeRequest
		wantCode codes.Code
	}{
		"missing volume id": {
			req:      &csi.ControllerModifyVolumeRequest{MutableParameters: map[string]string{"numberOfReplicas": "2"}},
			wantCode: codes.InvalidArgument,
		},
		"no mutable parameters": {
			req:      &csi.ControllerModifyVolumeRequest{VolumeId: "test-vol"},
			wantCode: codes.InvalidArgument,
		},
		"unknown parameter": {
			req: &csi.ControllerModifyVolumeRequest{
				VolumeId:          "test-vol",
				MutableParameters: map[string]string{"noSuchParameter": "x"},
			},
			wantCode: codes.InvalidArgument,
		},
		"immutable parameter": {
			req: &csi.ControllerModifyVolumeRequest{
				VolumeId:          "test-vol",
				MutableParameters: map[string]string{"dataEngine": "v2"},
			},
			wantCode: codes.InvalidArgument,
		},
		"invalid value": {
			req: &csi.ControllerModifyVolumeRequest{
				VolumeId:          "test-vol",
				MutableParameters: map[string]string{"numberOfReplicas": "abc"},
			},
			wantCode: codes.InvalidArgument,
		},
		"invalid enum value": {
			req: &csi.ControllerModifyVolumeRequest{
				VolumeId:          "test-vol",
				MutableParameters: map[string]string{"dataLocality": "somewhere"},
			},
			wantCode: codes.InvalidArgument,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			cs := newTestControllerServer(t)
			_, err := cs.ControllerModifyVolume(context.Background(), tc.req)
			require.Error(t, err)
			assert.Equal(t, tc.wantCode, status.Code(err), err.Error())
		})
	}
}

// fakeLonghornAPI serves the parts of the Longhorn REST API that
// ControllerModifyVolume uses: the schema listing, GET of one volume and POST
// of volume actions. It records every action call.
type fakeLonghornAPI struct {
	mu         sync.Mutex
	volume     *longhornclient.Volume // nil: GET returns 404
	actions    []string               // actions the volume offers
	getFails   bool                   // GET returns 500
	failAction string                 // this action returns 500
	calls      []fakeActionCall
}

type fakeActionCall struct {
	action string
	input  map[string]any
}

func newFakeLonghornAPI(t *testing.T, api *fakeLonghornAPI) *longhornclient.RancherClient {
	t.Helper()

	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		api.mu.Lock()
		defer api.mu.Unlock()

		base := server.URL + "/v1"
		w.Header().Set("Content-Type", "application/json")

		switch {
		case r.URL.Path == "/v1":
			w.Header().Set("X-API-Schemas", base)
			_ = json.NewEncoder(w).Encode(longhornclient.Schemas{Data: []longhornclient.Schema{{
				Resource: longhornclient.Resource{
					Id:    longhornclient.VOLUME_TYPE,
					Type:  "schema",
					Links: map[string]string{longhornclient.COLLECTION: base + "/volumes"},
				},
				ResourceMethods: []string{http.MethodGet},
			}}})
			return

		case strings.HasPrefix(r.URL.Path, "/v1/volumes/"):
			name := strings.TrimPrefix(r.URL.Path, "/v1/volumes/")
			if r.Method == http.MethodPost {
				action := r.URL.Query().Get("action")
				input := map[string]any{}
				_ = json.NewDecoder(r.Body).Decode(&input)
				api.calls = append(api.calls, fakeActionCall{action: action, input: input})
				if action == api.failAction {
					w.WriteHeader(http.StatusInternalServerError)
					_, _ = w.Write([]byte(`{"message":"injected failure"}`))
					return
				}
			} else if api.getFails {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"message":"injected failure"}`))
				return
			}
			if api.volume == nil || api.volume.Name != name {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			v := *api.volume
			v.Resource = longhornclient.Resource{
				Id:      name,
				Type:    longhornclient.VOLUME_TYPE,
				Links:   map[string]string{"self": base + "/volumes/" + name},
				Actions: map[string]string{},
			}
			for _, a := range api.actions {
				v.Actions[a] = base + "/volumes/" + name + "?action=" + a
			}
			_ = json.NewEncoder(w).Encode(v)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(server.Close)

	client, err := longhornclient.NewRancherClient(&longhornclient.ClientOpts{Url: server.URL})
	require.NoError(t, err)
	return client
}

func (api *fakeLonghornAPI) actionNames() []string {
	api.mu.Lock()
	defer api.mu.Unlock()
	names := []string{}
	for _, c := range api.calls {
		names = append(names, c.action)
	}
	return names
}

func TestControllerModifyVolume(t *testing.T) {
	const volumeName = "test-vol"
	attachedActions := []string{"updateReplicaCount", "updateDataLocality", "updateReplicaSoftAntiAffinity"}
	detachedActions := []string{"updateDataLocality", "updateReplicaSoftAntiAffinity", "updateUblkQueueDepth"}

	volume := func(mutate func(v *longhornclient.Volume)) *longhornclient.Volume {
		v := &longhornclient.Volume{
			Name:                    volumeName,
			State:                   string(longhorn.VolumeStateAttached),
			NumberOfReplicas:        3,
			DataLocality:            string(longhorn.DataLocalityDisabled),
			DataEngine:              string(longhorn.DataEngineTypeV1),
			ReplicaSoftAntiAffinity: string(longhorn.ReplicaSoftAntiAffinityDefault),
		}
		if mutate != nil {
			mutate(v)
		}
		return v
	}

	tests := map[string]struct {
		api         *fakeLonghornAPI
		params      map[string]string
		wantCode    codes.Code // codes.OK means success
		wantActions []string
		wantInputs  []map[string]any
	}{
		"volume not found": {
			api:      &fakeLonghornAPI{},
			params:   map[string]string{"numberOfReplicas": "2"},
			wantCode: codes.NotFound,
		},
		"volume lookup fails": {
			api:      &fakeLonghornAPI{volume: volume(nil), getFails: true},
			params:   map[string]string{"numberOfReplicas": "2"},
			wantCode: codes.Internal,
		},
		"volume creating": {
			api: &fakeLonghornAPI{
				volume:  volume(func(v *longhornclient.Volume) { v.State = string(longhorn.VolumeStateCreating) }),
				actions: attachedActions,
			},
			params:   map[string]string{"numberOfReplicas": "2"},
			wantCode: codes.FailedPrecondition,
		},
		"volume cloning": {
			api: &fakeLonghornAPI{
				volume:  volume(func(v *longhornclient.Volume) { v.CloneStatus.State = string(longhorn.VolumeCloneStateInitiated) }),
				actions: attachedActions,
			},
			params:   map[string]string{"numberOfReplicas": "2"},
			wantCode: codes.FailedPrecondition,
		},
		"DR volume": {
			api: &fakeLonghornAPI{
				volume:  volume(func(v *longhornclient.Volume) { v.Standby = true }),
				actions: attachedActions,
			},
			params:   map[string]string{"numberOfReplicas": "2"},
			wantCode: codes.FailedPrecondition,
		},
		"volume restoring": {
			api: &fakeLonghornAPI{
				volume:  volume(func(v *longhornclient.Volume) { v.RestoreRequired = true }),
				actions: attachedActions,
			},
			params:   map[string]string{"numberOfReplicas": "2"},
			wantCode: codes.FailedPrecondition,
		},
		"nothing changed": {
			api:      &fakeLonghornAPI{volume: volume(nil), actions: attachedActions},
			params:   map[string]string{"numberOfReplicas": "3", "dataLocality": string(longhorn.DataLocalityDisabled)},
			wantCode: codes.OK,
		},
		"change replica count": {
			api:         &fakeLonghornAPI{volume: volume(nil), actions: attachedActions},
			params:      map[string]string{"numberOfReplicas": "2"},
			wantCode:    codes.OK,
			wantActions: []string{"updateReplicaCount"},
			wantInputs:  []map[string]any{{"replicaCount": float64(2)}},
		},
		"only changed values are sent": {
			api: &fakeLonghornAPI{volume: volume(nil), actions: attachedActions},
			params: map[string]string{
				"numberOfReplicas": "3",
				"dataLocality":     string(longhorn.DataLocalityBestEffort),
			},
			wantCode:    codes.OK,
			wantActions: []string{"updateDataLocality"},
			wantInputs:  []map[string]any{{"dataLocality": string(longhorn.DataLocalityBestEffort)}},
		},
		"switch to strict-local lowers replicas first": {
			api: &fakeLonghornAPI{volume: volume(nil), actions: attachedActions},
			params: map[string]string{
				"numberOfReplicas": "1",
				"dataLocality":     string(longhorn.DataLocalityStrictLocal),
			},
			wantCode:    codes.OK,
			wantActions: []string{"updateReplicaCount", "updateDataLocality"},
		},
		"strict-local with 3 replicas is rejected": {
			api:      &fakeLonghornAPI{volume: volume(nil), actions: attachedActions},
			params:   map[string]string{"dataLocality": string(longhorn.DataLocalityStrictLocal)},
			wantCode: codes.InvalidArgument,
		},
		"replica count on detached volume waits": {
			api: &fakeLonghornAPI{
				volume:  volume(func(v *longhornclient.Volume) { v.State = string(longhorn.VolumeStateDetached) }),
				actions: detachedActions,
			},
			params:   map[string]string{"numberOfReplicas": "2"},
			wantCode: codes.FailedPrecondition,
		},
		"nothing is applied if one action is unavailable": {
			api: &fakeLonghornAPI{
				volume:  volume(func(v *longhornclient.Volume) { v.State = string(longhorn.VolumeStateDetached) }),
				actions: detachedActions,
			},
			params: map[string]string{
				"numberOfReplicas": "2",
				"dataLocality":     string(longhorn.DataLocalityBestEffort),
			},
			wantCode: codes.FailedPrecondition,
		},
		"action failure stops the apply": {
			api: &fakeLonghornAPI{volume: volume(nil), actions: attachedActions, failAction: "updateDataLocality"},
			params: map[string]string{
				"numberOfReplicas":        "2",
				"dataLocality":            string(longhorn.DataLocalityBestEffort),
				"replicaSoftAntiAffinity": string(longhorn.ReplicaSoftAntiAffinityEnabled),
			},
			wantCode:    codes.Internal,
			wantActions: []string{"updateDataLocality"},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			cs := newTestControllerServer(t)
			cs.apiClient = newFakeLonghornAPI(t, tc.api)

			_, err := cs.ControllerModifyVolume(context.Background(), &csi.ControllerModifyVolumeRequest{
				VolumeId:          volumeName,
				MutableParameters: tc.params,
			})
			assert.Equal(t, tc.wantCode, status.Code(err), "error: %v", err)

			wantActions := tc.wantActions
			if wantActions == nil {
				wantActions = []string{}
			}
			assert.Equal(t, wantActions, tc.api.actionNames())
			// The client also sends the input's empty links/actions, so only
			// compare the fields the test cares about.
			for i, want := range tc.wantInputs {
				for field, value := range want {
					assert.Equal(t, value, tc.api.calls[i].input[field], "call %d field %s", i, field)
				}
			}
		})
	}
}
