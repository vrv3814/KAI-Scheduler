// Copyright 2026 NVIDIA CORPORATION
// SPDX-License-Identifier: Apache-2.0

package reclaim

import (
	"fmt"
	"sort"
	"strings"
	"testing"

	"go.uber.org/mock/gomock"
	"gopkg.in/h2non/gock.v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/actions/allocate"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/actions/reclaim"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/actions/stalegangeviction"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/api/common_info"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/api/pod_info"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/api/pod_status"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/api/podgroup_info"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/api/podgroup_info/subgroup_info"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/api/topology_info"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/constants"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/framework"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/test_utils"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/test_utils/jobs_fake"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/test_utils/nodes_fake"
	"github.com/kai-scheduler/KAI-scheduler/pkg/scheduler/test_utils/tasks_fake"
	kaiv1alpha1 "github.com/kai-scheduler/api/kai/v1alpha1"
	enginev2alpha2 "github.com/kai-scheduler/api/scheduling/v2alpha2"
)

const (
	policyTopologyName  = "policy-clique-topology"
	policyCliqueLabel   = "nvidia.com/gpu.clique"
	policyVictimJob     = "victim-x"
	policyProtectedJob  = "protected-y"
	policyIncomingJob   = "incoming-gang"
	policyVictimQueue   = "dynamo"
	policyIncomingQueue = "default-queue"
	policyParentQueue   = "default"
)

func TestReclaimTopologySearchesAlternateVictimDestination(t *testing.T) {
	runDestinationPolicyExperiment(t, "default-unlimited", "")
}

func TestReclaimTopologyNominatedDestinationControl(t *testing.T) {
	runDestinationPolicyExperiment(t, "default-unlimited with victim nominated to node-d", "node-d")
}

func runDestinationPolicyExperiment(t *testing.T, configuration, nominatedDestination string) {
	t.Helper()
	defer gock.Off()
	test_utils.InitTestingInfrastructure()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ssn := test_utils.BuildSession(buildDestinationPolicyTopology(), ctrl)
	if len(ssn.QueueOrderFns) == 0 {
		t.Fatal("expected the default proportion queue ordering functions")
	}
	for _, task := range ssn.ClusterInfo.PodGroupInfos[common_info.PodGroupID(policyVictimJob)].GetAllPodsMap() {
		if nominatedDestination == "" {
			if task.Pod.Status.NominatedNodeName != "" {
				t.Fatalf("unexpected nominated node on %s", task.Name)
			}
			continue
		}
		task.Pod.Status.NominatedNodeName = nominatedDestination
	}

	var trace []string
	var allocationOrder []string
	ssn.AddPreJobAllocationFn(func(job *podgroup_info.PodGroupInfo) {
		allocationOrder = append(allocationOrder, job.Name)
		trace = append(trace, "begin "+job.Name)
	})
	ssn.AddEventHandler(&framework.EventHandler{
		AllocateFunc: func(event *framework.Event) {
			trace = append(trace, policyTraceEvent("place", event.Task))
		},
		DeallocateFunc: func(event *framework.Event) {
			trace = append(trace, policyTraceEvent("remove", event.Task))
		},
	})

	allocate.New().Execute(ssn)
	assertPolicyTask(t, ssn, policyVictimJob, 0, pod_status.Running, "node-a")
	assertPolicyTask(t, ssn, policyVictimJob, 1, pod_status.Running, "node-a")
	assertPolicyTask(t, ssn, policyProtectedJob, 0, pod_status.Running, "node-b")
	for taskIndex := 0; taskIndex < 3; taskIndex++ {
		assertPolicyTask(t, ssn, policyIncomingJob, taskIndex, pod_status.Pending, "")
	}
	if t.Failed() {
		t.Fatalf("allocate did not preserve the required initial state; trace:\n%s", strings.Join(trace, "\n"))
	}

	trace = nil
	allocationOrder = nil
	reclaim.New().Execute(ssn)
	stalegangeviction.New().Execute(ssn)

	t.Logf("configuration: %s", configuration)
	t.Logf("reclaim job allocation order: %s", strings.Join(allocationOrder, " -> "))
	t.Logf("final task layout:\n%s", destinationPolicyLayout(ssn))
	t.Logf("reclaim simulation trace:\n%s", strings.Join(trace, "\n"))
	assertDestinationPolicyLayout(t, ssn)
}

func buildDestinationPolicyTopology() test_utils.TestTopologyBasic {
	unlimited := float64(-1)
	zeroPriority := 0
	return test_utils.TestTopologyBasic{
		Name:                     "default-policy victim destination fidelity",
		DisableDefaultDepartment: true,
		Departments: []test_utils.TestDepartmentBasic{{
			Name:           policyParentQueue,
			DeservedGPUs:   unlimited,
			MaxAllowedGPUs: unlimited,
		}},
		Nodes: map[string]nodes_fake.TestNodeBasic{
			"node-a": {GPUs: 4, Labels: map[string]string{policyCliqueLabel: "clique1", "kubernetes.io/hostname": "node-a"}},
			"node-c": {GPUs: 4, Labels: map[string]string{policyCliqueLabel: "clique1", "kubernetes.io/hostname": "node-c"}},
			"node-b": {GPUs: 4, Labels: map[string]string{policyCliqueLabel: "clique2", "kubernetes.io/hostname": "node-b"}},
			"node-d": {GPUs: 4, Labels: map[string]string{policyCliqueLabel: "clique2", "kubernetes.io/hostname": "node-d"}},
		},
		Topologies: []*kaiv1alpha1.Topology{{
			ObjectMeta: metav1.ObjectMeta{Name: policyTopologyName},
			Spec: kaiv1alpha1.TopologySpec{Levels: []kaiv1alpha1.TopologyLevel{
				{NodeLabel: policyCliqueLabel},
				{NodeLabel: "kubernetes.io/hostname"},
			}},
		}},
		Jobs: []*jobs_fake.TestJobBasic{
			{
				Name:                policyVictimJob,
				RequiredGPUsPerTask: 2,
				RequiredCPUsPerTask: 1,
				Priority:            0,
				Preemptibility:      enginev2alpha2.Preemptible,
				QueueName:           policyVictimQueue,
				Tasks: []*tasks_fake.TestTaskBasic{
					{NodeName: "node-a", State: pod_status.Running},
					{NodeName: "node-a", State: pod_status.Running, RequiredGPUs: ptr.To[int64](0)},
				},
			},
			{
				Name:                policyProtectedJob,
				RequiredGPUsPerTask: 4,
				Priority:            constants.PriorityInferenceNumber,
				Preemptibility:      enginev2alpha2.NonPreemptible,
				QueueName:           policyVictimQueue,
				Tasks: []*tasks_fake.TestTaskBasic{
					{NodeName: "node-b", State: pod_status.Running},
				},
			},
			{
				Name:                policyIncomingJob,
				RequiredGPUsPerTask: 4,
				RequiredCPUsPerTask: 1,
				Priority:            0,
				Preemptibility:      enginev2alpha2.Preemptible,
				QueueName:           policyIncomingQueue,
				RootSubGroupSet: subgroup_info.NewSubGroupSet(
					subgroup_info.RootSubGroupSetName,
					&topology_info.TopologyConstraintInfo{
						Topology:       policyTopologyName,
						RequiredLevel:  policyCliqueLabel,
						PreferredLevel: "kubernetes.io/hostname",
					},
				),
				Tasks: []*tasks_fake.TestTaskBasic{
					{State: pod_status.Pending},
					{State: pod_status.Pending},
					{State: pod_status.Pending, RequiredGPUs: ptr.To[int64](0)},
				},
			},
		},
		Queues: []test_utils.TestQueueBasic{
			{
				Name: policyVictimQueue, ParentQueue: policyParentQueue, Priority: &zeroPriority,
				DeservedGPUs: unlimited, MaxAllowedGPUs: unlimited, GPUOverQuotaWeight: 1,
			},
			{
				Name: policyIncomingQueue, ParentQueue: policyParentQueue, Priority: &zeroPriority,
				DeservedGPUs: unlimited, MaxAllowedGPUs: unlimited, GPUOverQuotaWeight: 1,
			},
		},
		Mocks: &test_utils.TestMock{CacheRequirements: &test_utils.CacheMocking{
			NumberOfCacheBinds:      3,
			NumberOfCacheEvictions:  2,
			NumberOfPipelineActions: 5,
		}},
	}
}

func assertDestinationPolicyLayout(t *testing.T, ssn *framework.Session) {
	t.Helper()
	assertPolicyTask(t, ssn, policyVictimJob, 0, pod_status.Pipelined, "node-d")
	victimFrontend := destinationPolicyTask(t, ssn, policyVictimJob, 1)
	if victimFrontend != nil {
		restored := victimFrontend.Status == pod_status.Running && victimFrontend.NodeName == "node-a"
		moved := victimFrontend.Status == pod_status.Pipelined && victimFrontend.NodeName == "node-d"
		if !restored && !moved {
			t.Errorf("victim frontend = (%s, %q), want Running on node-a or Pipelined on node-d",
				victimFrontend.Status, victimFrontend.NodeName)
		}
	}
	assertPolicyTask(t, ssn, policyProtectedJob, 0, pod_status.Running, "node-b")

	workerNodes := map[string]bool{}
	for taskIndex := 0; taskIndex < 2; taskIndex++ {
		task := destinationPolicyTask(t, ssn, policyIncomingJob, taskIndex)
		if task == nil {
			continue
		}
		if task.Status != pod_status.Pipelined {
			t.Errorf("incoming worker %s status = %s, want Pipelined", task.Name, task.Status)
		}
		workerNodes[task.NodeName] = true
	}
	if !workerNodes["node-a"] || !workerNodes["node-c"] || len(workerNodes) != 2 {
		t.Errorf("incoming worker nodes = %v, want node-a and node-c", workerNodes)
	}

	frontend := destinationPolicyTask(t, ssn, policyIncomingJob, 2)
	if frontend == nil {
		return
	}
	if frontend.Status != pod_status.Pipelined {
		t.Errorf("incoming frontend status = %s, want Pipelined", frontend.Status)
	}
	node, found := ssn.ClusterInfo.Nodes[frontend.NodeName]
	if !found || node.Node.Labels[policyCliqueLabel] != "clique1" {
		t.Errorf("incoming frontend node = %q, want clique1", frontend.NodeName)
	}
}

func assertPolicyTask(
	t *testing.T, ssn *framework.Session, jobName string, taskIndex int,
	wantStatus pod_status.PodStatus, wantNode string,
) {
	t.Helper()
	task := destinationPolicyTask(t, ssn, jobName, taskIndex)
	if task == nil {
		return
	}
	if task.Status != wantStatus || task.NodeName != wantNode {
		t.Errorf("task %s = (%s, %q), want (%s, %q)",
			task.Name, task.Status, task.NodeName, wantStatus, wantNode)
	}
}

func destinationPolicyTask(
	t *testing.T, ssn *framework.Session, jobName string, taskIndex int,
) *pod_info.PodInfo {
	t.Helper()
	job := ssn.ClusterInfo.PodGroupInfos[common_info.PodGroupID(jobName)]
	if job == nil {
		t.Errorf("job %s not found", jobName)
		return nil
	}
	taskName := fmt.Sprintf("%s-%d", jobName, taskIndex)
	task, found := job.GetAllPodsMap()[common_info.PodID(taskName)]
	if !found {
		t.Errorf("task %s not found", taskName)
		return nil
	}
	return task
}

func destinationPolicyLayout(ssn *framework.Session) string {
	var lines []string
	for _, jobName := range []string{policyVictimJob, policyProtectedJob, policyIncomingJob} {
		job := ssn.ClusterInfo.PodGroupInfos[common_info.PodGroupID(jobName)]
		for _, task := range job.GetAllPodsMap() {
			lines = append(lines, fmt.Sprintf("%s: status=%s node=%q", task.Name, task.Status, task.NodeName))
		}
	}
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}

func policyTraceEvent(operation string, task *pod_info.PodInfo) string {
	return fmt.Sprintf("%s %s on %s (%s)", operation, task.Name, task.NodeName, task.Status)
}
