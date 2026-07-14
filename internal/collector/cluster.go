package collector

import (
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/mrlhansen/idrac_exporter/internal/config"
	"github.com/mrlhansen/idrac_exporter/internal/version"
)

// Health precedence used when rolling up health from children to parent.
// Higher value wins.
var healthRank = map[string]int{
	"OK":       0,
	"Unknown":  1,
	"Warning":  2,
	"Critical": 3,
}

func normalizeHealth(h string) string {
	if h == "" {
		return "Unknown"
	}
	return h
}

// worseHealth returns the more severe of two health strings.
func worseHealth(a, b string) string {
	a = normalizeHealth(a)
	b = normalizeHealth(b)
	ra, ok := healthRank[a]
	if !ok {
		ra = 1
	}
	rb, ok := healthRank[b]
	if !ok {
		rb = 1
	}
	if rb > ra {
		return b
	}
	return a
}

// TreeNode is a generic tree-shaped node used to represent the full
// cluster/host state as JSON. Every physical or logical component
// (host, chassis, CPU, DIMM, drive, PSU, fan, sensor, NIC, port, ...)
// is represented as a TreeNode so that downstream consumers can walk
// the tree generically without knowing every vendor-specific schema.
type TreeNode struct {
	Id         string         `json:"id,omitempty"`
	Name       string         `json:"name,omitempty"`
	Type       string         `json:"type"`
	Health     string         `json:"health"`
	State      string         `json:"state,omitempty"`
	Attributes map[string]any `json:"attributes,omitempty"`
	Children   []*TreeNode    `json:"children,omitempty"`
}

// NewNode creates a leaf/group node and normalizes its health value.
func NewNode(nodeType, id, name, health, state string) *TreeNode {
	return &TreeNode{
		Id:     id,
		Name:   name,
		Type:   nodeType,
		Health: normalizeHealth(health),
		State:  state,
	}
}

// AddChild appends a child node and rolls its health up into the parent
// when the parent does not already carry a more specific health value
// of its own (group/container nodes start out as "Unknown" and inherit
// the worst health of their children).
func (n *TreeNode) AddChild(child *TreeNode) {
	if child == nil {
		return
	}
	n.Children = append(n.Children, child)
	n.Health = worseHealth(n.Health, child.Health)
}

func (n *TreeNode) SetAttr(key string, value any) {
	if n.Attributes == nil {
		n.Attributes = map[string]any{}
	}
	n.Attributes[key] = value
}

// HostState represents the full discovered state of a single target/host.
type HostState struct {
	Target      string    `json:"target"`
	Reachable   bool      `json:"reachable"`
	Error       string    `json:"error,omitempty"`
	Vendor      string    `json:"vendor,omitempty"`
	Health      string    `json:"health"`
	CollectedAt time.Time `json:"collected_at"`
	Root        *TreeNode `json:"root,omitempty"`
}

// ClusterState is the full response returned by the /cluster endpoint.
type ClusterState struct {
	Timestamp      time.Time      `json:"timestamp"`
	ExporterVer    string         `json:"exporter_version"`
	ExporterRev    string         `json:"exporter_revision"`
	TargetCount    int            `json:"target_count"`
	OverallHealth  string         `json:"overall_health"`
	HealthSummary  map[string]int `json:"health_summary"`
	Hosts          []*HostState   `json:"hosts"`
}

var vendorNames = map[int]string{
	UNKNOWN:    "Unknown",
	DELL:       "Dell",
	HPE:        "HPE",
	LENOVO:     "Lenovo",
	INSPUR:     "Inspur",
	H3C:        "H3C",
	INVENTEC:   "Inventec",
	FUJITSU:    "Fujitsu",
	SUPERMICRO: "Supermicro",
	ADVANTECH:  "Advantech",
	HUAWEI:     "Huawei",
}

func vendorName(v int) string {
	if s, ok := vendorNames[v]; ok {
		return s
	}
	return "Unknown"
}

// GetClusterState builds the full JSON tree for every configured target
// (mirrors the list of targets exposed by /discover) and returns an
// aggregated cluster-wide view suitable for storage/consumption by an
// external backend or UI.
func GetClusterState() *ClusterState {
	var targets []string
	config.Config.Mutex.Lock()
	for t := range config.Config.Hosts {
		if t == "default" {
			continue
		}
		targets = append(targets, t)
	}
	config.Config.Mutex.Unlock()
	sort.Strings(targets)

	cs := &ClusterState{
		Timestamp:     time.Now().UTC(),
		ExporterVer:   version.Version,
		ExporterRev:   version.Revision,
		TargetCount:   len(targets),
		HealthSummary: map[string]int{"OK": 0, "Warning": 0, "Critical": 0, "Unknown": 0},
	}

	var wg sync.WaitGroup
	var mtx sync.Mutex
	hosts := make([]*HostState, len(targets))

	for i, target := range targets {
		wg.Add(1)
		go func(i int, target string) {
			defer wg.Done()
			hs := BuildHostState(target, "")
			mtx.Lock()
			hosts[i] = hs
			mtx.Unlock()
		}(i, target)
	}
	wg.Wait()

	overall := "OK"
	for _, hs := range hosts {
		cs.Hosts = append(cs.Hosts, hs)
		h := normalizeHealth(hs.Health)
		cs.HealthSummary[h]++
		overall = worseHealth(overall, h)
	}
	if len(hosts) == 0 {
		overall = "Unknown"
	}
	cs.OverallHealth = overall

	return cs
}

// BuildHostState fetches and assembles the full component tree for a
// single target host, using (and reusing/caching) the same Collector and
// Redfish client machinery used by the /metrics endpoint.
func BuildHostState(target, auth string) *HostState {
	hs := &HostState{
		Target:      target,
		CollectedAt: time.Now().UTC(),
	}

	c, err := GetCollector(target, auth)
	if err != nil {
		hs.Reachable = false
		hs.Health = "Unknown"
		hs.Error = err.Error()
		return hs
	}

	client := c.client
	client.redfish.RefreshSession()
	hs.Reachable = true
	hs.Vendor = vendorName(client.vendor)

	root := NewNode("host", target, target, "Unknown", "")

	if len(client.path.RackPDUs) > 0 {
		client.buildPDUsTree(root)
	} else {
		client.buildSystemTree(root)
		client.buildChassisTree(root)
		client.buildProcessorsTree(root)
		client.buildMemoryTree(root)
		client.buildStorageTree(root)
		client.buildNetworkTree(root)
		client.buildPowerTree(root)
		client.buildThermalTree(root)
		client.buildManagerTree(root)
		client.buildDellExtraTree(root)
	}

	hs.Root = root
	hs.Health = root.Health
	return hs
}

func (client *Client) buildSystemTree(root *TreeNode) {
	if client.path.System == "" {
		return
	}
	resp := SystemResponse{}
	ok := client.redfish.Get(client.path.System, &resp)
	if !ok {
		root.AddChild(NewNode("system", "system", "System", "Unknown", "Error"))
		return
	}

	if client.vendor == HPE && resp.IndicatorLED == "" {
		resp.IndicatorLED = resp.Oem.Hpe.IndicatorLED
	}

	n := NewNode("system", "system", resp.Name, resp.Status.Health, resp.Status.State)
	n.SetAttr("manufacturer", resp.Manufacturer)
	n.SetAttr("model", resp.Model)
	n.SetAttr("sku", resp.SKU)
	n.SetAttr("serial_number", resp.SerialNumber)
	n.SetAttr("asset_tag", resp.AssetTag)
	n.SetAttr("bios_version", resp.BiosVersion)
	n.SetAttr("hostname", resp.HostName)
	n.SetAttr("power_state", resp.PowerState)
	n.SetAttr("indicator_led", resp.IndicatorLED)
	if resp.LocationIndicatorActive != nil {
		n.SetAttr("indicator_active", *resp.LocationIndicatorActive)
	}
	n.SetAttr("system_type", resp.SystemType)
	n.SetAttr("part_number", resp.PartNumber)
	n.SetAttr("health_rollup", resp.Status.HealthRollup)
	if resp.MemorySummary != nil {
		n.SetAttr("total_memory_gib", resp.MemorySummary.TotalSystemMemoryGiB)
		n.SetAttr("memory_mirroring", resp.MemorySummary.MemoryMirroring)
		n.SetAttr("memory_health", resp.MemorySummary.Status.Health)
	}
	if resp.ProcessorSummary != nil {
		n.SetAttr("cpu_count", resp.ProcessorSummary.Count)
		n.SetAttr("cpu_model", resp.ProcessorSummary.Model)
		n.SetAttr("cpu_health", resp.ProcessorSummary.Status.Health)
		n.SetAttr("logical_processor_count", resp.ProcessorSummary.LogicalProcessorCount)
	}
	if resp.Boot != nil {
		n.SetAttr("boot_source_override_target", resp.Boot.BootSourceOverrideTarget)
		n.SetAttr("boot_source_override_enabled", resp.Boot.BootSourceOverrideEnabled)
	}

	root.AddChild(n)
}

func (client *Client) buildChassisTree(root *TreeNode) {
	group := GroupResponse{}
	// We don't retain the chassis collection path, so rediscover via root each time
	var rootResp V1Response
	if !client.redfish.Get(redfishRootPath, &rootResp) {
		return
	}
	if !client.redfish.Get(rootResp.Chassis.OdataId, &group) {
		return
	}

	chassisGroup := NewNode("chassis_group", "chassis", "Chassis", "Unknown", "")
	for _, link := range group.Members.GetLinks() {
		chassis := ChassisResponse{}
		if !client.redfish.Get(link, &chassis) {
			continue
		}
		id := link
		n := NewNode("chassis", id, chassis.Name, chassis.Status.Health, chassis.Status.State)
		n.SetAttr("manufacturer", chassis.Manufacturer)
		n.SetAttr("model", chassis.Model)
		n.SetAttr("chassis_type", chassis.ChassisType)
		n.SetAttr("serial_number", chassis.SerialNumber)
		n.SetAttr("part_number", chassis.PartNumber)
		n.SetAttr("sku", chassis.SKU)
		n.SetAttr("asset_tag", chassis.AssetTag)
		n.SetAttr("power_state", chassis.PowerState)
		n.SetAttr("indicator_led", chassis.IndicatorLED)
		n.SetAttr("health_rollup", chassis.Status.HealthRollup)
		if chassis.LocationIndicatorActive != nil {
			n.SetAttr("indicator_active", *chassis.LocationIndicatorActive)
		}
		if chassis.PhysicalSecurity != nil {
			n.SetAttr("intrusion_sensor", chassis.PhysicalSecurity.IntrusionSensor)
		}
		chassisGroup.AddChild(n)
	}
	root.AddChild(chassisGroup)
}

func (client *Client) buildProcessorsTree(root *TreeNode) {
	if client.path.Processors == "" {
		return
	}
	group := GroupResponse{}
	if !client.redfish.Get(client.path.Processors, &group) {
		return
	}

	grp := NewNode("processors", "processors", "Processors", "Unknown", "")
	for _, link := range group.Members.GetLinks() {
		resp := Processor{}
		if !client.redfish.Get(link, &resp) {
			continue
		}
		if resp.ProcessorType != "" && resp.ProcessorType != "CPU" {
			continue
		}
		if (client.vendor == HPE) && (client.version == 4) {
			if resp.Status.State == "" && resp.Status.Health != "" {
				resp.Status.State = StateEnabled
			}
		}

		id := resp.Id
		if id == "" {
			id = link
		}
		n := NewNode("processor", id, resp.Model, resp.Status.Health, resp.Status.State)
		n.SetAttr("manufacturer", resp.Manufacturer)
		n.SetAttr("family", resp.Family)
		n.SetAttr("socket", resp.Socket.String())
		n.SetAttr("total_cores", resp.TotalCores)
		n.SetAttr("total_threads", resp.TotalThreads)
		n.SetAttr("total_enabled_cores", resp.TotalEnabledCores)
		if resp.MaxSpeedMHz != nil {
			n.SetAttr("max_speed_mhz", *resp.MaxSpeedMHz)
		}
		if resp.OperatingSpeedMHz != nil {
			n.SetAttr("operating_speed_mhz", *resp.OperatingSpeedMHz)
		}
		n.SetAttr("architecture", resp.ProcessorArchitecture.String())
		n.SetAttr("instruction_set", resp.InstructionSet.String())
		grp.AddChild(n)
	}
	root.AddChild(grp)
}

func (client *Client) buildMemoryTree(root *TreeNode) {
	if client.path.Memory == "" {
		return
	}
	group := GroupResponse{}
	if !client.redfish.Get(client.path.Memory, &group) {
		return
	}

	grp := NewNode("memory", "memory", "Memory", "Unknown", "")
	totalMiB := 0
	for _, link := range group.Members.GetLinks() {
		m := Memory{}
		if !client.redfish.Get(link, &m) {
			continue
		}
		if (m.Status.State == StateAbsent) || (m.Id == "" && m.DeviceLocator == "") {
			continue
		}

		if (client.vendor == HPE) && (client.version == 4) {
			m.RankCount = m.Rank
			m.MemoryDeviceType = m.DIMMType
			m.Status.Health = m.DIMMStatus
			m.CapacityMiB = m.SizeMB
		}

		id := m.Id
		if id == "" {
			id = m.DeviceLocator
		}
		n := NewNode("dimm", id, m.DeviceLocator, m.Status.Health, m.Status.State)
		n.SetAttr("manufacturer", m.Manufacturer)
		n.SetAttr("part_number", m.PartNumber)
		n.SetAttr("serial_number", m.SerialNumber)
		n.SetAttr("capacity_mib", m.CapacityMiB)
		n.SetAttr("operating_speed_mhz", m.OperatingSpeedMhz)
		n.SetAttr("memory_type", m.MemoryDeviceType)
		n.SetAttr("error_correction", m.ErrorCorrection)
		n.SetAttr("rank_count", m.RankCount)
		grp.AddChild(n)
		totalMiB += m.CapacityMiB
	}
	grp.SetAttr("total_capacity_mib", totalMiB)
	root.AddChild(grp)
}

func (client *Client) buildStorageTree(root *TreeNode) {
	if client.path.Storage == "" {
		return
	}
	group := GroupResponse{}
	if !client.redfish.Get(client.path.Storage, &group) {
		return
	}

	storageGroup := NewNode("storage", "storage", "Storage", "Unknown", "")

	for _, link := range group.Members.GetLinks() {
		storage := Storage{}
		if !client.redfish.Get(link, &storage) {
			continue
		}

		if (client.vendor == HPE) && (client.version == 4) {
			grp := GroupResponse{}
			if client.redfish.Get(link+"DiskDrives/", &grp) {
				storage.Drives = grp.Members
			}
		}

		sNode := NewNode("storage_controller_group", storage.Id, storage.Name, storage.Status.Health, storage.Status.State)

		drivesNode := NewNode("drives", storage.Id+"-drives", "Drives", "Unknown", "")
		for _, dlink := range storage.Drives.GetLinks() {
			drive := StorageDrive{}
			if !client.redfish.Get(dlink, &drive) {
				continue
			}
			if drive.Status.State == StateAbsent {
				continue
			}

			if (client.vendor == HPE) && (client.version == 4) {
				drive.CapacityBytes = 1024 * 1024 * drive.CapacityMiB
				drive.Protocol = drive.InterfaceType
			}

			dn := NewNode("drive", drive.Id, drive.Model, drive.Status.Health, drive.Status.State)
			dn.SetAttr("manufacturer", drive.Manufacturer)
			dn.SetAttr("media_type", drive.MediaType)
			dn.SetAttr("capacity_bytes", drive.CapacityBytes)
			dn.SetAttr("protocol", drive.Protocol)
			dn.SetAttr("serial_number", drive.SerialNumber)
			dn.SetAttr("part_number", drive.PartNumber)
			dn.SetAttr("revision", drive.Revision)
			dn.SetAttr("rotation_speed_rpm", drive.RotationSpeedRPM)
			if drive.PredictedLifeLeft != nil {
				dn.SetAttr("predicted_life_left_percent", *drive.PredictedLifeLeft)
			}
			if drive.LocationIndicatorActive != nil {
				dn.SetAttr("indicator_active", *drive.LocationIndicatorActive)
			}
			drivesNode.AddChild(dn)
		}
		if len(drivesNode.Children) > 0 {
			sNode.AddChild(drivesNode)
		}

		if !((client.vendor == HPE) && (client.version == 4)) {
			ctrlNode := NewNode("controllers", storage.Id+"-controllers", "Controllers", "Unknown", "")
			if c := storage.Controllers.OdataId; len(c) > 0 {
				grp := GroupResponse{}
				if client.redfish.Get(c, &grp) {
					for _, clink := range grp.Members.GetLinks() {
						ctlr := StorageController{}
						if !client.redfish.Get(clink, &ctlr) {
							continue
						}
						ctrlNode.AddChild(storageControllerNode(&ctlr))
					}
				}
			} else {
				for _, ctlr := range storage.StorageControllers {
					ctlrCopy := ctlr
					if len(ctlrCopy.MemberId) > 0 {
						ctlrCopy.Id = ctlrCopy.MemberId
					}
					ctrlNode.AddChild(storageControllerNode(&ctlrCopy))
				}
			}
			if len(ctrlNode.Children) > 0 {
				sNode.AddChild(ctrlNode)
			}

			if c := storage.Volumes.OdataId; len(c) > 0 {
				grp := GroupResponse{}
				if client.redfish.Get(c, &grp) {
					volNode := NewNode("volumes", storage.Id+"-volumes", "Volumes", "Unknown", "")
					for _, vlink := range grp.Members.GetLinks() {
						vol := StorageVolume{}
						if !client.redfish.Get(vlink, &vol) {
							continue
						}
						vn := NewNode("volume", vol.Id, vol.Name, vol.Status.Health, vol.Status.State)
						vn.SetAttr("capacity_bytes", vol.CapacityBytes)
						vn.SetAttr("raid_type", vol.RAIDType)
						vn.SetAttr("volume_type", vol.VolumeType)
						vn.SetAttr("media_span_count", vol.MediaSpanCount)
						vn.SetAttr("encrypted", vol.Encrypted)
						vn.SetAttr("drive_count", vol.Links.DrivesCount)
						volNode.AddChild(vn)
					}
					if len(volNode.Children) > 0 {
						sNode.AddChild(volNode)
					}
				}
			}
		}

		storageGroup.AddChild(sNode)
	}

	root.AddChild(storageGroup)
}

func storageControllerNode(ctlr *StorageController) *TreeNode {
	n := NewNode("storage_controller", ctlr.Id, ctlr.Name, ctlr.Status.Health, ctlr.Status.State)
	n.SetAttr("manufacturer", ctlr.Manufacturer)
	n.SetAttr("model", ctlr.Model)
	n.SetAttr("firmware_version", ctlr.FirmwareVersion)
	n.SetAttr("serial_number", ctlr.SerialNumber)
	n.SetAttr("speed_gbps", ctlr.SpeedGbps)
	if ctlr.CacheSummary != nil {
		n.SetAttr("cache_size_mib", ctlr.CacheSummary.TotalCacheSizeMiB)
		n.SetAttr("cache_health", ctlr.CacheSummary.Status.Health)
	}
	return n
}

func (client *Client) buildNetworkTree(root *TreeNode) {
	if client.path.Network == "" {
		return
	}
	group := GroupResponse{}
	if !client.redfish.Get(client.path.Network, &group) {
		return
	}

	netGroup := NewNode("network", "network", "Network Adapters", "Unknown", "")
	for _, link := range group.Members.GetLinks() {
		ni := NetworkAdapter{}
		if !client.redfish.Get(link, &ni) {
			continue
		}

		if (client.vendor == HPE) && (client.version == 4) {
			if ni.Model == "" {
				ni.Model = ni.Name
			}
			an := NewNode("network_adapter", ni.Id, ni.Name, ni.Status.Health, ni.Status.State)
			an.SetAttr("manufacturer", ni.Manufacturer)
			an.SetAttr("model", ni.Model)
			portsNode := NewNode("ports", ni.Id+"-ports", "Ports", "Unknown", "")
			for n, p := range ni.PhysicalPorts {
				pn := NewNode("port", strconv.Itoa(n), strconv.Itoa(n), "Unknown", "")
				pn.SetAttr("mac_address", p.MacAddress)
				pn.SetAttr("speed_mbps", p.SpeedMbps)
				pn.SetAttr("full_duplex", p.FullDuplex)
				portsNode.AddChild(pn)
			}
			if len(portsNode.Children) > 0 {
				an.AddChild(portsNode)
			}
			netGroup.AddChild(an)
			continue
		}

		an := NewNode("network_adapter", ni.Id, ni.Name, ni.Status.Health, ni.Status.State)
		an.SetAttr("manufacturer", ni.Manufacturer)
		an.SetAttr("model", ni.Model)
		an.SetAttr("part_number", ni.PartNumber)
		an.SetAttr("serial_number", ni.SerialNumber)
		an.SetAttr("sku", ni.SKU)

		ports := GroupResponse{}
		if client.redfish.Get(ni.GetPorts(), &ports) {
			portsNode := NewNode("ports", ni.Id+"-ports", "Ports", "Unknown", "")
			for _, plink := range ports.Members.GetLinks() {
				port := NetworkPort{}
				if !client.redfish.Get(plink, &port) {
					continue
				}
				pn := NewNode("port", port.Id, port.Name, port.Status.Health, port.Status.State)
				pn.SetAttr("link_status", port.LinkStatus)
				pn.SetAttr("current_link_speed_mbps", port.CurrentLinkSpeedMbps)
				pn.SetAttr("current_speed_gbps", port.CurrentSpeedGbps)
				pn.SetAttr("max_speed_gbps", port.MaxSpeedGbps)
				pn.SetAttr("link_up", port.LinkStatus == "LinkUp" || port.LinkStatus == "Up")
				portsNode.AddChild(pn)
			}
			if len(portsNode.Children) > 0 {
				an.AddChild(portsNode)
			}
		}
		netGroup.AddChild(an)
	}
	root.AddChild(netGroup)
}

func (client *Client) buildPowerTree(root *TreeNode) {
	if client.path.Power != "" {
		client.buildPowerOldTree(root)
		return
	}
	if client.path.PowerSubsystem != "" {
		client.buildPowerNewTree(root)
	}
}

func (client *Client) buildPowerOldTree(root *TreeNode) {
	resp := PowerResponse{}
	if !client.redfish.Get(client.path.Power, &resp) {
		return
	}

	powerNode := NewNode("power", "power", "Power", "Unknown", "")

	psuNode := NewNode("power_supplies", "power-supplies", "Power Supplies", "Unknown", "")
	for i, psu := range resp.PowerSupplies {
		if psu.Status.State == StateAbsent {
			continue
		}
		id := strconv.Itoa(i)
		n := NewNode("power_supply", id, psu.Name, psu.Status.Health, psu.Status.State)
		n.SetAttr("manufacturer", psu.Manufacturer)
		n.SetAttr("model", psu.Model)
		n.SetAttr("serial_number", psu.SerialNumber)
		n.SetAttr("firmware_version", psu.FirmwareVersion)
		n.SetAttr("power_supply_type", psu.PowerSupplyType)
		n.SetAttr("capacity_watts", psu.PowerCapacityWatts)
		n.SetAttr("input_watts", psu.PowerInputWatts)
		n.SetAttr("output_watts", psu.GetOutputPower())
		n.SetAttr("input_voltage", psu.LineInputVoltage)
		n.SetAttr("efficiency_percent", psu.EfficiencyPercent)
		psuNode.AddChild(n)
	}
	if len(psuNode.Children) > 0 {
		powerNode.AddChild(psuNode)
	}

	controlNode := NewNode("power_control", "power-control", "Power Control", "Unknown", "")
	for i, pc := range resp.PowerControl {
		id := strconv.Itoa(i)
		n := NewNode("power_control_unit", id, pc.Name, "Unknown", "")
		n.SetAttr("consumed_watts", pc.PowerConsumedWatts)
		n.SetAttr("capacity_watts", pc.PowerCapacityWatts)
		if pc.PowerMetrics != nil {
			n.SetAttr("avg_consumed_watts", pc.PowerMetrics.AvgConsumedWatts)
			n.SetAttr("max_consumed_watts", pc.PowerMetrics.MaxConsumedWatts)
			n.SetAttr("min_consumed_watts", pc.PowerMetrics.MinConsumedWatts)
			n.SetAttr("interval_minutes", pc.PowerMetrics.IntervalInMinutes)
		}
		controlNode.AddChild(n)
	}
	if len(controlNode.Children) > 0 {
		powerNode.AddChild(controlNode)
	}

	if len(powerNode.Children) > 0 {
		root.AddChild(powerNode)
	}
}

func (client *Client) buildPowerNewTree(root *TreeNode) {
	power := PowerSubsystem{}
	if !client.redfish.Get(client.path.PowerSubsystem, &power) {
		return
	}

	powerNode := NewNode("power", "power", "Power", power.Status.Health, power.Status.State)
	powerNode.SetAttr("capacity_watts", power.CapacityWatts)
	powerNode.SetAttr("allocated_watts", power.Allocation.AllocatedWatts)
	powerNode.SetAttr("requested_watts", power.Allocation.RequestedWatts)

	if power.PowerSupplies.OdataId != "" {
		group := GroupResponse{}
		if client.redfish.Get(power.PowerSupplies.OdataId, &group) {
			psuNode := NewNode("power_supplies", "power-supplies", "Power Supplies", "Unknown", "")
			for _, link := range group.Members.GetLinks() {
				psu := PowerSupply{}
				if !client.redfish.Get(link, &psu) {
					continue
				}
				n := NewNode("power_supply", psu.Id, psu.Name, psu.Status.Health, psu.Status.State)
				n.SetAttr("manufacturer", psu.Manufacturer)
				n.SetAttr("model", psu.Model)
				n.SetAttr("serial_number", psu.SerialNumber)
				n.SetAttr("firmware_version", psu.FirmwareVersion)
				n.SetAttr("capacity_watts", psu.PowerCapacityWatts)

				if psu.Metrics.OdataId != "" {
					m := PowerSupplyMetrics{}
					if client.redfish.Get(psu.Metrics.OdataId, &m) {
						if m.InputVoltage != nil {
							n.SetAttr("input_voltage", m.InputVoltage.Reading)
						}
						if m.InputPowerWatts != nil {
							n.SetAttr("input_watts", m.InputPowerWatts.Reading)
						}
						if m.OutputPowerWatts != nil {
							n.SetAttr("output_watts", m.OutputPowerWatts.Reading)
						}
					}
				}
				psuNode.AddChild(n)
			}
			if len(psuNode.Children) > 0 {
				powerNode.AddChild(psuNode)
			}
		}
	}

	root.AddChild(powerNode)
}

func (client *Client) buildThermalTree(root *TreeNode) {
	if client.path.Thermal != "" {
		client.buildThermalOldTree(root)
		return
	}
	if client.path.ThermalSubsystem != "" {
		client.buildThermalNewTree(root)
	}
}

func (client *Client) buildThermalOldTree(root *TreeNode) {
	resp := ThermalResponse{}
	if !client.redfish.Get(client.path.Thermal, &resp) {
		return
	}

	thermalNode := NewNode("thermal", "thermal", "Thermal", "Unknown", "")

	fansNode := NewNode("fans", "fans", "Fans", "Unknown", "")
	for n, f := range resp.Fans {
		if f.Status.State != StateEnabled {
			continue
		}
		name := f.GetName()
		id := f.GetId(n)
		fn := NewNode("fan", id, name, f.Status.Health, f.Status.State)
		fn.SetAttr("reading", f.GetReading())
		fn.SetAttr("units", f.GetUnits())
		fansNode.AddChild(fn)
	}
	if len(fansNode.Children) > 0 {
		thermalNode.AddChild(fansNode)
	}

	tempsNode := NewNode("temperatures", "temperatures", "Temperatures", "Unknown", "")
	for n, t := range resp.Temperatures {
		if t.Status.State != StateEnabled || t.ReadingCelsius < 0 {
			continue
		}
		id := t.GetId(n)
		tn := NewNode("temperature_sensor", id, t.Name, t.Status.Health, t.Status.State)
		tn.SetAttr("reading_celsius", t.ReadingCelsius)
		tn.SetAttr("physical_context", t.PhysicalContext)
		tempsNode.AddChild(tn)
	}
	if len(tempsNode.Children) > 0 {
		thermalNode.AddChild(tempsNode)
	}

	if len(thermalNode.Children) > 0 {
		root.AddChild(thermalNode)
	}
}

func (client *Client) buildThermalNewTree(root *TreeNode) {
	thermal := ThermalSubsystem{}
	if !client.redfish.Get(client.path.ThermalSubsystem, &thermal) {
		return
	}

	thermalNode := NewNode("thermal", "thermal", "Thermal", "Unknown", "")

	if thermal.Fans.OdataId != "" {
		group := GroupResponse{}
		if client.redfish.Get(thermal.Fans.OdataId, &group) {
			fansNode := NewNode("fans", "fans", "Fans", "Unknown", "")
			for _, link := range group.Members.GetLinks() {
				fan := ThermalFan{}
				if !client.redfish.Get(link, &fan) {
					continue
				}
				fn := NewNode("fan", fan.Id, fan.Name, fan.Status.Health, fan.Status.State)
				if fan.SpeedPercent.SpeedRPM != nil {
					fn.SetAttr("reading", *fan.SpeedPercent.SpeedRPM)
					fn.SetAttr("units", "rpm")
				} else if fan.SpeedPercent.Reading != nil {
					fn.SetAttr("reading", *fan.SpeedPercent.Reading)
					fn.SetAttr("units", "percent")
				}
				fansNode.AddChild(fn)
			}
			if len(fansNode.Children) > 0 {
				thermalNode.AddChild(fansNode)
			}
		}
	}

	if thermal.ThermalMetrics.OdataId != "" {
		temp := ThermalMetrics{}
		if client.redfish.Get(thermal.ThermalMetrics.OdataId, &temp) {
			tempsNode := NewNode("temperatures", "temperatures", "Temperatures", "Unknown", "")
			for n, c := range temp.TemperatureReadingsCelsius {
				if c.Reading == nil {
					continue
				}
				name := c.DeviceName
				if name == "" {
					name = c.DataSourceUri
				}
				tn := NewNode("temperature_sensor", strconv.Itoa(n), name, "Unknown", "")
				tn.SetAttr("reading_celsius", *c.Reading)
				tn.SetAttr("physical_context", c.PhysicalContext)
				tempsNode.AddChild(tn)
			}
			if len(tempsNode.Children) > 0 {
				thermalNode.AddChild(tempsNode)
			}
		}
	}

	if len(thermalNode.Children) > 0 {
		root.AddChild(thermalNode)
	}
}

func (client *Client) buildManagerTree(root *TreeNode) {
	if client.path.Manager == "" {
		return
	}
	mgr := ManagerResponse{}
	if !client.redfish.Get(client.path.Manager, &mgr) {
		return
	}

	n := NewNode("manager", mgr.Id, mgr.Name, mgr.Status.Health, mgr.Status.State)
	n.SetAttr("manager_type", mgr.ManagerType)
	n.SetAttr("model", mgr.Model)
	n.SetAttr("firmware_version", mgr.FirmwareVersion)
	n.SetAttr("service_identification", mgr.ServiceIdentification)
	n.SetAttr("timezone", mgr.TimeZoneName)
	root.AddChild(n)
}

func (client *Client) buildDellExtraTree(root *TreeNode) {
	if client.vendor != DELL {
		return
	}
	if !contains(client.path.Extra, DellSystemPath) {
		return
	}

	resp := DellSystem{}
	if !client.redfish.Get(DellSystemPath, &resp) {
		return
	}

	n := NewNode("dell_extra", "dell-extra", "Dell System Rollups", "Unknown", "")
	n.SetAttr("battery_rollup_status", resp.BatteryRollupStatus)
	n.SetAttr("cooling_rollup_status", resp.CoolingRollupStatus)
	n.SetAttr("current_rollup_status", resp.CurrentRollupStatus)
	n.SetAttr("fan_rollup_status", resp.FanRollupStatus)
	n.SetAttr("intrusion_rollup_status", resp.IntrusionRollupStatus)
	n.SetAttr("licensing_rollup_status", resp.LicensingRollupStatus)
	n.SetAttr("power_supply_rollup_status", resp.PSRollupStatus)
	n.SetAttr("sel_rollup_status", resp.SELRollupStatus)
	n.SetAttr("storage_rollup_status", resp.StorageRollupStatus)
	n.SetAttr("system_health_rollup_status", resp.SystemHealthRollupStatus)
	n.SetAttr("temp_rollup_status", resp.TempRollupStatus)
	n.SetAttr("estimated_system_airflow_cfm", resp.EstimatedSystemAirflowCFM)
	root.AddChild(n)
}

func (client *Client) buildPDUsTree(root *TreeNode) {
	pduGroup := NewNode("pdus", "pdus", "Rack PDUs", "Unknown", "")
	for _, path := range client.path.RackPDUs {
		pd := PowerDistribution{}
		if !client.redfish.Get(path, &pd) {
			continue
		}
		id := pd.Id.String()
		n := NewNode("pdu", id, pd.Name, pd.Status.Health, pd.Status.State)
		n.SetAttr("manufacturer", pd.Manufacturer)
		n.SetAttr("model", pd.Model)
		n.SetAttr("serial_number", pd.SerialNumber)
		n.SetAttr("firmware_version", pd.FirmwareVersion)
		n.SetAttr("equipment_type", pd.EquipmentType)

		if pd.Metrics.OdataId != "" {
			pdm := PowerDistributionMetrics{}
			if client.redfish.Get(pd.Metrics.OdataId, &pdm) {
				n.SetAttr("power_watts", pdm.PowerWatts.Reading)
				n.SetAttr("apparent_va", pdm.PowerWatts.ApparentVA)
				n.SetAttr("power_factor", pdm.PowerWatts.PowerFactor)
				n.SetAttr("energy_kwh", pdm.EnergykWh.Reading)
			}
		}
		pduGroup.AddChild(n)
	}
	root.AddChild(pduGroup)
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}
