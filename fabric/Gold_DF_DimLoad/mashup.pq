[DefaultOutputDestinationSettings = [DestinationDefinition = [Kind = "Reference", QueryName = "DefaultDestination", IsNewTarget = true], UpdateMethod = [Kind = "Append"], DestinationTypeSettings = [Kind = "Table"]], StagingDefinition = [Kind = "FastCopy"]]
section Section1;
shared NavigationQuery = let
  Source = Fabric.Warehouse([CreateNavigationProperties = false, HierarchicalNavigation = true])
in
  Source;
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "DimAgency_DataDestination", IsNewTarget = false], Settings = [Kind = "Manual", AllowCreation = false, ColumnSettings = [Mappings = {[SourceColumnName = "AgencyId", DestinationColumnName = "AgencyId"], [SourceColumnName = "AgencyName", DestinationColumnName = "AgencyName"], [SourceColumnName = "City", DestinationColumnName = "City"], [SourceColumnName = "StateCode", DestinationColumnName = "StateCode"], [SourceColumnName = "Channel", DestinationColumnName = "Channel"], [SourceColumnName = "CommissionRate", DestinationColumnName = "CommissionRate"]}], DynamicSchema = false, UpdateMethod = [Kind = "Replace"], TypeSettings = [Kind = "Table"]]]}]
shared DimAgency = let
  Source = Lakehouse.Contents(null),
  Navigation = Source{[workspaceId = "."]}[Data],
  #"Navigation 1" = #"Navigation"{[lakehouseName = "Insurance_LH"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Id = "Silver.agency", ItemKind = "Table"]}[Data],
  #"Choose columns" = Table.SelectColumns(#"Navigation 2", {"AgencyId", "AgencyName", "City", "StateCode", "Channel", "CommissionRate"})
in
  #"Choose columns";
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "DimVehicles_DataDestination", IsNewTarget = false], Settings = [Kind = "Manual", AllowCreation = false, ColumnSettings = [Mappings = {[SourceColumnName = "VehicleId", DestinationColumnName = "VehicleId"], [SourceColumnName = "InsuredId", DestinationColumnName = "InsuredId"], [SourceColumnName = "Make", DestinationColumnName = "Make"], [SourceColumnName = "Model", DestinationColumnName = "Model"], [SourceColumnName = "VehicleType", DestinationColumnName = "VehicleType"], [SourceColumnName = "AnnualMileageBand", DestinationColumnName = "AnnualMileageBand"], [SourceColumnName = "GaragingState", DestinationColumnName = "GaragingStateCode"]}], DynamicSchema = false, UpdateMethod = [Kind = "Replace"], TypeSettings = [Kind = "Table"]]]}]
shared DimVehicles = let
  Source = Lakehouse.Contents(null),
  Navigation = Source{[workspaceId = "."]}[Data],
  #"Navigation 1" = #"Navigation"{[lakehouseName = "Insurance_LH"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Id = "Silver.vehicles", ItemKind = "Table"]}[Data],
  #"Choose columns" = Table.SelectColumns(#"Navigation 2", {"VehicleId", "InsuredId", "ModelYear", "Make", "Model", "VehicleType", "AnnualMileageBand", "GaragingState"})
in
  #"Choose columns";
shared UQ_policyCoverages = let
  Source = Lakehouse.Contents(null),
  Navigation = Source{[workspaceId = "."]}[Data],
  #"Navigation 1" = Navigation{[lakehouseName = "Insurance_LH"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Id = "Bronze.policyCoverages", ItemKind = "Table"]}[Data],
  #"Choose columns" = Table.SelectColumns(#"Navigation 2", {"coverage_code"}),
  #"Renamed columns" = Table.RenameColumns(#"Choose columns", {{"coverage_code", "CoverageCode"}}),
  #"Removed duplicates" = Table.Distinct(#"Renamed columns", {"CoverageCode"})
in
  #"Removed duplicates";
shared refCoverage = let
  Source = Lakehouse.Contents(null),
  Navigation = Source{[workspaceId = "."]}[Data],
  #"Navigation 1" = #"Navigation"{[lakehouseName = "Insurance_LH"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Id = "Silver.coverageReference", ItemKind = "Table"]}[Data],
  #"Choose columns" = Table.SelectColumns(#"Navigation 2", {"CoverageCode", "CoverageName", "CoverageGroup"})
in
  #"Choose columns";
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "DimClaim_DataDestination", IsNewTarget = false], Settings = [Kind = "Manual", AllowCreation = false, ColumnSettings = [Mappings = {[SourceColumnName = "ClaimId", DestinationColumnName = "ClaimId"], [SourceColumnName = "PolicyId", DestinationColumnName = "PolicyId"], [SourceColumnName = "VehicleId", DestinationColumnName = "VehicleId"], [SourceColumnName = "LossDate", DestinationColumnName = "LossDate"], [SourceColumnName = "ReportDate", DestinationColumnName = "ReportDate"], [SourceColumnName = "ClaimStatus", DestinationColumnName = "ClaimStatus"], [SourceColumnName = "CauseOfLoss", DestinationColumnName = "CauseOfLoss"], [SourceColumnName = "FaultIndicator", DestinationColumnName = "FaultIndicator"], [SourceColumnName = "BodilyInjuryIndicator", DestinationColumnName = "BodilyInjuryIndicator"], [SourceColumnName = "CaseReserveAmount", DestinationColumnName = "CaseReserveAmount"]}], DynamicSchema = false, UpdateMethod = [Kind = "Replace"], TypeSettings = [Kind = "Table"]]]}]
shared DimClaim = let
  Source = Lakehouse.Contents(null),
  Navigation = Source{[workspaceId = "."]}[Data],
  #"Navigation 1" = Navigation{[lakehouseName = "Insurance_LH"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Id = "Silver.claims", ItemKind = "Table"]}[Data]
in
  #"Navigation 2";
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "DimInsured_DataDestination", IsNewTarget = false], Settings = [Kind = "Manual", AllowCreation = false, ColumnSettings = [Mappings = {[SourceColumnName = "InsuredId", DestinationColumnName = "InsuredId"], [SourceColumnName = "FirstName", DestinationColumnName = "FirstName"], [SourceColumnName = "LastName", DestinationColumnName = "LastName"], [SourceColumnName = "FullName", DestinationColumnName = "FullName"], [SourceColumnName = "DateOfBirth", DestinationColumnName = "DateOfBirth"], [SourceColumnName = "City", DestinationColumnName = "City"], [SourceColumnName = "ZipCode", DestinationColumnName = "ZipCode"], [SourceColumnName = "HouseholdDriverCount", DestinationColumnName = "HouseholdDriverCount"], [SourceColumnName = "CustomerAsOf", DestinationColumnName = "CustomerAsOf"]}], DynamicSchema = false, UpdateMethod = [Kind = "Replace"], TypeSettings = [Kind = "Table"]]]}]
shared DimInsured = let
  Source = Lakehouse.Contents(null),
  Navigation = Source{[workspaceId = "."]}[Data],
  #"Navigation 1" = Navigation{[lakehouseName = "Insurance_LH"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Id = "Silver.insureds", ItemKind = "Table"]}[Data]
in
  #"Navigation 2";
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "DimPolicy_DataDestination", IsNewTarget = false], Settings = [Kind = "Manual", AllowCreation = false, ColumnSettings = [Mappings = {[SourceColumnName = "PolicyId", DestinationColumnName = "PolicyId"], [SourceColumnName = "InsuredId", DestinationColumnName = "InsuredId"], [SourceColumnName = "AgencyId", DestinationColumnName = "AgencyId"], [SourceColumnName = "EffectiveDate", DestinationColumnName = "EffectiveDate"], [SourceColumnName = "ExpirationDate", DestinationColumnName = "ExpirationDate"], [SourceColumnName = "PolicyStatus", DestinationColumnName = "PolicyStatus"], [SourceColumnName = "TermMonths", DestinationColumnName = "TermMonths"], [SourceColumnName = "PaymentPlan", DestinationColumnName = "PaymentPlan"], [SourceColumnName = "RiskTier", DestinationColumnName = "RiskTier"]}], DynamicSchema = false, UpdateMethod = [Kind = "Replace"], TypeSettings = [Kind = "Table"]]]}]
shared DimPolicy = let
  Source = Lakehouse.Contents(null),
  Navigation = Source{[workspaceId = "."]}[Data],
  #"Navigation 1" = Navigation{[lakehouseName = "Insurance_LH"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Id = "Silver.policies", ItemKind = "Table"]}[Data]
in
  #"Navigation 2";
shared DimInsured_DataDestination = let
  Pattern = Fabric.Warehouse([CreateNavigationProperties = false, HierarchicalNavigation = true]),
  Navigation_1 = Pattern{[workspaceId = "."]}[Data],
  Navigation_2 = Navigation_1{[displayName = "InsuranceDW"]}[Data],
  Navigation_3 = Navigation_2{[Schema = "Gold"]}[Data],
  TableNavigation = Navigation_3{[Name = "DimInsured"]}[Data]
in
  TableNavigation;
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "DimDate_DataDestination", IsNewTarget = false], Settings = [Kind = "Manual", AllowCreation = false, ColumnSettings = [Mappings = {[SourceColumnName = "Date_PK", DestinationColumnName = "Date_PK"], [SourceColumnName = "Date", DestinationColumnName = "Date"], [SourceColumnName = "Year", DestinationColumnName = "Year"], [SourceColumnName = "Quarter", DestinationColumnName = "Quarter"], [SourceColumnName = "Month", DestinationColumnName = "Month"], [SourceColumnName = "Day", DestinationColumnName = "Day"], [SourceColumnName = "MonthName", DestinationColumnName = "MonthName"]}], DynamicSchema = false, UpdateMethod = [Kind = "Replace"], TypeSettings = [Kind = "Table"]]]}]
shared DimDate = let
  Source = Lakehouse.Contents(null),
  Navigation = Source{[workspaceId = "."]}[Data],
  #"Navigation 1" = Navigation{[lakehouseName = "Insurance_LH"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Id = "Silver.calendar", ItemKind = "Table"]}[Data],
  #"Added custom" = Table.TransformColumnTypes(Table.AddColumn(#"Navigation 2", "Date_PK", each Number.FromText(
    Date.ToText([Date], "yyyyMMdd")
)), {{"Date_PK", Int64.Type}}),
  #"Reordered columns" = Table.ReorderColumns(#"Added custom", {"Date_PK", "Date", "Year", "Quarter", "Month", "Day", "MonthName"})
in
  #"Reordered columns";
shared DimAgency_DataDestination = let
  Pattern = Fabric.Warehouse([HierarchicalNavigation = true, CreateNavigationProperties = false]),
  Navigation_1 = Pattern{[workspaceId = "."]}[Data],
  Navigation_2 = Navigation_1{[displayName = "InsuranceDW"]}[Data],
  Navigation_3 = Navigation_2{[Schema = "Gold"]}[Data],
  TableNavigation = Navigation_3{[Name = "DimAgency"]}[Data]
in
  TableNavigation;
shared DimVehicles_DataDestination = let
  Pattern = Fabric.Warehouse([HierarchicalNavigation = true, CreateNavigationProperties = false]),
  Navigation_1 = Pattern{[workspaceId = "."]}[Data],
  Navigation_2 = Navigation_1{[displayName = "InsuranceDW"]}[Data],
  Navigation_3 = Navigation_2{[Schema = "Gold"]}[Data],
  TableNavigation = Navigation_3{[Name = "DimVehicle"]}[Data]
in
  TableNavigation;
shared DimClaim_DataDestination = let
  Pattern = Fabric.Warehouse([HierarchicalNavigation = true, CreateNavigationProperties = false]),
  Navigation_1 = Pattern{[workspaceId = "."]}[Data],
  Navigation_2 = Navigation_1{[displayName = "InsuranceDW"]}[Data],
  Navigation_3 = Navigation_2{[Schema = "Gold"]}[Data],
  TableNavigation = Navigation_3{[Name = "DimClaim"]}[Data]
in
  TableNavigation;
shared DimPolicy_DataDestination = let
  Pattern = Fabric.Warehouse([HierarchicalNavigation = true, CreateNavigationProperties = false]),
  Navigation_1 = Pattern{[workspaceId = "."]}[Data],
  Navigation_2 = Navigation_1{[displayName = "InsuranceDW"]}[Data],
  Navigation_3 = Navigation_2{[Schema = "Gold"]}[Data],
  TableNavigation = Navigation_3{[Name = "DimPolicy"]}[Data]
in
  TableNavigation;
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "Merge_DataDestination", IsNewTarget = false], Settings = [Kind = "Manual", AllowCreation = false, ColumnSettings = [Mappings = {[SourceColumnName = "CoverageCode", DestinationColumnName = "CoverageCode"], [SourceColumnName = "CoverageName", DestinationColumnName = "CoverageName"], [SourceColumnName = "CoverageGroup", DestinationColumnName = "CoverageGroup"]}], DynamicSchema = false, UpdateMethod = [Kind = "Replace"], TypeSettings = [Kind = "Table"]]]}]
shared DimCoverage = let
  Source = Table.NestedJoin(UQ_policyCoverages, {"CoverageCode"}, refCoverage, {"CoverageCode"}, "DimCoverage", JoinKind.LeftOuter),
  #"Expanded DimCoverage" = Table.ExpandTableColumn(Source, "DimCoverage", {"CoverageName", "CoverageGroup"}, {"CoverageName", "CoverageGroup"})
in
  #"Expanded DimCoverage";
shared Merge_DataDestination = let
  Pattern = Fabric.Warehouse([HierarchicalNavigation = true, CreateNavigationProperties = false]),
  Navigation_1 = Pattern{[workspaceId = "."]}[Data],
  Navigation_2 = Navigation_1{[displayName = "InsuranceDW"]}[Data],
  Navigation_3 = Navigation_2{[Schema = "Gold"]}[Data],
  TableNavigation = Navigation_3{[Name = "DimCoverage"]}[Data]
in
  TableNavigation;
shared DefaultDestination = let
  Source = Fabric.Warehouse([HierarchicalNavigation = true, CreateNavigationProperties = false]),
  #"Navigation 1" = Source{[workspaceId = "."]}[Data],
  #"Navigation 2" = #"Navigation 1"{[displayName = "InsuranceDW"]}[Data],
  #"Navigation 3" = #"Navigation 2"{[Schema = "Gold"]}[Data]
in
  #"Navigation 3";
shared DimDate_DataDestination = let
  Pattern = Fabric.Warehouse([HierarchicalNavigation = true, CreateNavigationProperties = false]),
  Navigation_1 = Pattern{[workspaceId = "."]}[Data],
  Navigation_2 = Navigation_1{[displayName = "InsuranceDW"]}[Data],
  Navigation_3 = Navigation_2{[Schema = "Gold"]}[Data],
  TableNavigation = Navigation_3{[Name = "DimDate"]}[Data]
in
  TableNavigation;
