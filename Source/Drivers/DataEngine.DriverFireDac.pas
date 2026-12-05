{
  ------------------------------------------------------------------------------
  DataEngine
  High-performance database engine abstraction framework for Delphi and Lazarus.

  SPDX-License-Identifier: MIT
  Copyright (c) 2025-2026 Isaque Pinheiro

  Licensed under the MIT License.
  See the LICENSE file in the project root for full license information.
  ------------------------------------------------------------------------------
}

unit DataEngine.DriverFireDac;

interface

uses
  DB,
  Classes,
  SysUtils,
  StrUtils,
  Variants,
  FireDAC.Comp.Client,
  FireDAC.Comp.Script,
  FireDAC.Comp.ScriptCommands,
  FireDAC.DApt,
  FireDAC.Stan.Param,
  FireDAC.Phys.Intf,
  FireDAC.Stan.Intf,
  FireDAC.Stan.Option,
  FireDAC.Stan.Error,
  // Epic 25 — cross-platform FireDAC registration. On Windows these factories are
  // auto-registered via VCL-side units; a standalone/console/Linux build does NOT
  // pull those, so register them explicitly here: the definition manager, the
  // Firebird physical driver, and a HEADLESS wait-UI (ConsoleUI.Wait works on both
  // Windows and Linux, unlike the VCL-only VCLUI.Wait).
  FireDAC.Stan.Def,
  FireDAC.Phys.FB,
  FireDAC.ConsoleUI.Wait,
  DataEngine.DriverConnection,
  DataEngine.FactoryInterfaces,
  DataEngine.Metadata.Manager;

type
  TFDQueryHelper = class Helper for TFDQuery
  public
    function AsParams: TParams;
  end;

  TDriverFireDAC = class(TDriverConnection)
  private
    function _GetTransactionActive: TFDTransaction;
    procedure _DoMonitorLog(ASender, AInitiator: TObject; var AException: Exception);
  protected
    FConnection: TFDConnection;
    FSQLScript: TFDScript;
    procedure _InternalExecuteDirect(const ASQL: String; const AParams: TParams = nil); override;
    function _IsAlive: Boolean; override;
  public
    constructor Create(const AConnection: TComponent; const ADriverTransaction: TDriverTransaction;
      const ADriver: TDriverName; const AMonitorCallback: TMonitorProc;
      const ACache: IDBCacheProvider = nil; const AMetadataCache: IDBMetadataCache = nil); override;
    destructor Destroy; override;
    procedure Connect; override;
    procedure Disconnect; override;
    procedure ExecuteScript(const AScript: String); override;
    procedure AddScript(const AScript: String); override;
    procedure ExecuteScripts; override;
    procedure ApplyUpdates(const ADataSets: array of IDBDataSet); override;
    function IsConnected: Boolean; override;
    function CreateQuery: IDBQuery; override;
    function CreateDataSet(const ASQL: String = ''): IDBDataSet; override;
    function GetSQLScripts: String; override;
    function BulkLoader: IDBBulkLoader; override;
  end;

  TDriverQueryFireDAC = class(TDriverQuery)
  private
    FFDQuery: TFDQuery;
    function _GetTransactionActive: TFDTransaction;
    procedure _SyncParamsFromFD;
    procedure _SyncParamsToFD(const ATarget: TFDQuery);
  protected
    procedure _SetCommandText(const ACommandText: String); override;
    function _GetCommandText: String; override;
  public
    constructor Create(const AConnection: TFDConnection;
      const ADriverTransaction: TDriverTransaction;
      const AMonitorCallback: TMonitorProc; const ADriver: TDriverName;
      const ACache: IDBCacheProvider = nil; const AMetadataCache: IDBMetadataCache = nil);
    destructor Destroy; override;
    procedure _InternalExecuteDirect; override;
    function _InternalExecuteQuery: IDBDataSet; override;
    function RowsAffected: UInt32; override;
    function _GetParams: TParams; override;
    procedure Prepare; override;
    procedure Unprepare; override;
    function ParamByName(const AValue: string): TParam; override;
  end;

  TDriverDataSetFireDAC = class(TDriverDataSet<TFDQuery>)
  protected
    procedure _SetUniDirectional(const Value: Boolean); override;
    procedure _SetReadOnly(const Value: Boolean); override;
    procedure _SetCachedUpdates(const Value: Boolean); override;
    procedure _SetCommandText(const ACommandText: String); override;
    function _GetCommandText: String; override;
    procedure _SetFetchOptions(const Value: TFetchOptions); override;
  public
    constructor Create(const ADataSet: TFDQuery; const AMonitorCallback: TMonitorProc); reintroduce;
    procedure Open; override;
    procedure ApplyUpdates; override;
    procedure CancelUpdates; override;
    function RowsAffected: UInt32; override;
    function IsUniDirectional: Boolean; override;
    function IsReadOnly: Boolean; override;
    function IsCachedUpdates: Boolean; override;
  end;

implementation
 
uses
  DataEngine.CacheManager,
  DataEngine.DriverFireDacBulkLoader;

function _IsCanonicalUuid36(const AValue: string): Boolean;
var
  LIdx: Integer;
  LCh: Char;
begin
  if Length(AValue) <> 36 then
    Exit(False);
  for LIdx := 1 to 36 do
  begin
    LCh := AValue[LIdx];
    if LIdx in [9, 14, 19, 24] then
    begin
      if LCh <> '-' then
        Exit(False);
    end
    else if not CharInSet(LCh, ['0'..'9', 'a'..'f', 'A'..'F']) then
      Exit(False);
  end;
  Result := True;
end;

function _IsJsonPayload(const AValue: string): Boolean;
var
  LTrim: string;
  LLen: Integer;
  LFirst: Char;
  LLast: Char;
begin
  LTrim := Trim(AValue);
  LLen := Length(LTrim);
  if LLen < 2 then
    Exit(False);
  LFirst := LTrim[1];
  LLast := LTrim[LLen];
  Result := ((LFirst = '{') and (LLast = '}') and ((LLen = 2) or (Pos(':', LTrim) > 0))) or
            ((LFirst = '[') and (LLast = ']'));
end;

procedure _NormalizePgTypedParams(const ADriver: TDriverName; const ATarget: TFDQuery);
var
  LFor: Integer;
  LFDParam: TFDParam;
  LStr: string;
begin
  if (ADriver <> dnPostgreSQL) or (ATarget = nil) then
    Exit;

  for LFor := 0 to ATarget.Params.Count - 1 do
  begin
    LFDParam := ATarget.Params[LFor];
    if LFDParam.IsNull or (LFDParam.DataTypeName <> '') then
      Continue;
    if LFDParam.DataType in [ftString, ftWideString, ftFixedChar, ftFixedWideChar, ftMemo, ftWideMemo] then
    begin
      LStr := Trim(LFDParam.AsString);
      if _IsCanonicalUuid36(LStr) then
      begin
        LFDParam.DataType := ftGuid;
        LFDParam.AsGUID := StringToGUID('{' + LStr + '}');
      end
      else if _IsJsonPayload(LStr) then
        LFDParam.DataTypeName := 'jsonb';
    end;
  end;
end;

{ TFDQueryHelper }

function TFDQueryHelper.AsParams: TParams;
var
  LFor: Int16;
begin
  Result := TParams.Create;
  for LFor := 0 to Self.Params.Count - 1 do
  begin
    Result.Add;
    Result[LFor].Name := Self.Params[LFor].Name;
    Result[LFor].ParamType := Self.Params[LFor].ParamType;
    Result[LFor].DataType := Self.Params[LFor].DataType;
    Result[LFor].Value := Self.Params[LFor].Value;
  end;
end;

{ TDriverFireDAC }

procedure TDriverFireDAC._DoMonitorLog(ASender, AInitiator: TObject;
  var AException: Exception);
begin
  _SetMonitorLog(AException.Message, FSQLScript.CurrentCommand.EngineIntf.CommandIntf.SQLText, nil);
end;

constructor TDriverFireDAC.Create(const AConnection: TComponent; const ADriverTransaction: TDriverTransaction;
  const ADriver: TDriverName; const AMonitorCallback: TMonitorProc;
  const ACache: IDBCacheProvider; const AMetadataCache: IDBMetadataCache);
begin
  inherited Create(AConnection, ADriverTransaction, ADriver, AMonitorCallback, ACache, AMetadataCache);
  FConnection := AConnection as TFDConnection;
  FSQLScript := TFDScript.Create(nil);
  try
    FSQLScript.Connection := FConnection;
    FSQLScript.SQLScripts.Add;
    FSQLScript.ScriptOptions.Reset;
    FSQLScript.ScriptOptions.BreakOnError := True;
    FSQLScript.ScriptOptions.RaisePLSQLErrors := True;
    FSQLScript.ScriptOptions.EchoCommands := ecNone;
    FSQLScript.ScriptOptions.CommandSeparator := ';';
    FSQLScript.ScriptOptions.CommitEachNCommands := 1000;
    FSQLScript.ScriptOptions.DropNonexistObj := True;
  except
    FreeAndNil(FSQLScript);
    raise;
  end;
end;

destructor TDriverFireDAC.Destroy;
begin
  FConnection := nil;
  FDriverTransaction := nil;
  FreeAndNil(FSQLScript);
  inherited;
end;

procedure TDriverFireDAC.Disconnect;
begin
  FConnection.Connected := False;
end;

procedure TDriverFireDAC._InternalExecuteDirect(const ASQL: String; const AParams: TParams = nil);
var
  LExeSQL: TFDQuery;
begin
  LExeSQL := TFDQuery.Create(nil);
  try
    LExeSQL.Connection := FConnection;
    LExeSQL.Transaction := _GetTransactionActive;
    LExeSQL.SQL.Text := ASQL;

    if Assigned(AParams) then
      LExeSQL.Params.Assign(AParams);
    _NormalizePgTypedParams(FDriver, LExeSQL);

    LExeSQL.Prepare;
    LExeSQL.Execute;
    FRowsAffected := LExeSQL.RowsAffected;
  finally
    FreeAndNil(LExeSQL);
  end;
end;

procedure TDriverFireDAC.ExecuteScript(const AScript: String);
begin
  AddScript(AScript);
  ExecuteScripts;
end;

procedure TDriverFireDAC.ExecuteScripts;
var
  LErrorLogged: Boolean;
  LCommand: IFDPhysCommand;
begin
  if FSQLScript.SQLScripts.Count = 0 then
    raise Exception.Create('No SQL scripts found to execute.');

  FRowsAffected := 0;
  FSQLScript.OnError := _DoMonitorLog;
  try
    if _GetTransactionActive = nil then
      raise Exception.Create('Transaction not assigned.');

    FSQLScript.Transaction := _GetTransactionActive;
    if not FSQLScript.ValidateAll then
      raise Exception.Create('One or more SQL scripts are invalid. Execution stopped.');
    try
      while FSQLScript.ExecuteStep do
      begin
        if Assigned(FSQLScript.CurrentCommand) and
           Supports(FSQLScript.CurrentCommand.EngineIntf.CommandIntf, IFDPhysCommand) then
        begin
          LCommand := FSQLScript.CurrentCommand.EngineIntf.CommandIntf;
          if LCommand.RowsAffected >= 0 then
            FRowsAffected := FRowsAffected + UInt32(LCommand.RowsAffected);
        end;
      end;
    except
      on E: EDatabaseError do
      begin
        _SetMonitorLog('Database error during script execution', E.Message, nil);
        raise;
      end;
      on E: Exception do
      begin
        _SetMonitorLog('General error during script execution', E.Message, nil);
        raise;
      end;
    end;  
  finally
    if FSQLScript.TotalErrors = 0 then
    begin
      _SetMonitorLog(FSQLScript.SQLScripts.Items[0].SQL.Text, FSQLScript.Transaction.Name, nil);
      _SetMonitorLog(Format('Script completed: %.1f%% done', [FSQLScript.TotalPct10Done / 10.0]),
                     FSQLScript.Transaction.Name, nil);
    end
    else
      _SetMonitorLog('Script execution completed with errors.', '', nil);

    if FSQLScript.SQLScripts.Count > 0 then
      FSQLScript.SQLScripts[0].SQL.Clear;

    FSQLScript.OnError := nil;
  end;
end;

function TDriverFireDAC.GetSQLScripts: String;
begin
  Result := 'Transaction: ' + FSQLScript.Transaction.Name + ' ' + FSQLScript.SQLScripts.Items[0].SQL.Text;
end;

procedure TDriverFireDAC.AddScript(const AScript: String);
var
  LSQLScript: TFDSQLScript;
begin
  if Self.GetDriver in [TDriverName.dnInterbase,
                        TDriverName.dnFirebird,
                        TDriverName.dnFirebird3] then
  begin
    LSQLScript := FSQLScript.SQLScripts.Items[0];
    if LSQLScript.SQL.Count = 0 then
      LSQLScript.SQL.Add('SET AUTOCOMMIT OFF');
  end;
  FSQLScript.SQLScripts[0].SQL.Add(AScript);
end;

procedure TDriverFireDAC.ApplyUpdates(const ADataSets: array of IDBDataSet);
var
  LDataSet: IDBDataSet;
begin
  inherited;
  for LDataSet in ADataSets do
    LDataSet.ApplyUpdates;
end;

procedure TDriverFireDAC.Connect;
begin
  FConnection.Connected := True;
end;

function TDriverFireDAC.IsConnected: Boolean;
begin
  Result := FConnection.Connected = True;
end;

function TDriverFireDAC._GetTransactionActive: TFDTransaction;
begin
  Result := FDriverTransaction.TransactionActive as TFDTransaction;
end;

function TDriverFireDAC.CreateQuery: IDBQuery;
begin
  Result := TDriverQueryFireDAC.Create(FConnection,
                                       FDriverTransaction,
                                       FMonitorCallback,
                                       FDriver,
                                       FCacheProvider,
                                       FMetadataCache);
end;

function TDriverFireDAC.BulkLoader: IDBBulkLoader;
begin
  Result := TDriverFireDACBulkLoader.Create(FConnection, _GetTransactionActive);
end;

function TDriverFireDAC.CreateDataSet(const ASQL: String): IDBDataSet;
var
  LDBQuery: IDBQuery;
begin
  LDBQuery := TDriverQueryFireDAC.Create(FConnection,
                                         FDriverTransaction,
                                         FMonitorCallback,
                                         FDriver,
                                         FCacheProvider,
                                         FMetadataCache);
  LDBQuery.CommandText := ASQL;
  Result := LDBQuery.ExecuteQuery;
end;

function TDriverFireDAC._IsAlive: Boolean;
begin
  try
    Result := FConnection.Connected and (FConnection.Ping);
  except
    Result := False;
  end;
end;

{ TDriverQueryFireDAC }

constructor TDriverQueryFireDAC.Create(const AConnection: TFDConnection;
  const ADriverTransaction: TDriverTransaction;
  const AMonitorCallback: TMonitorProc; const ADriver: TDriverName;
  const ACache: IDBCacheProvider; const AMetadataCache: IDBMetadataCache);
begin
  if AConnection = nil then
    raise EArgumentNilException.Create('AConnection cannot be nil');

  inherited Create(ADriverTransaction, AMonitorCallback, ADriver, ACache, AMetadataCache);

  FFDQuery := TFDQuery.Create(nil);
  try
    FFDQuery.Connection := AConnection;
  except
    if Assigned(FFDQuery) then
      FreeAndNil(FFDQuery);
    raise;
  end;
end;

destructor TDriverQueryFireDAC.Destroy;
begin
  FreeAndNil(FFDQuery);
  inherited;
end;

procedure TDriverQueryFireDAC._SyncParamsFromFD;
var
  LFor: Int16;
  LParams: TParams;
  LParam: TParam;
begin
  // Populate the TParams owned by TDriverQuery once per SQL assignment so
  // ParamByName/Params edits persist across reads without leaking TParams.
  LParams := inherited _GetParams;
  LParams.Clear;
  for LFor := 0 to FFDQuery.Params.Count - 1 do
  begin
    LParam := LParams.Add as TParam;
    LParam.Name := FFDQuery.Params[LFor].Name;
    LParam.ParamType := FFDQuery.Params[LFor].ParamType;
    LParam.DataType := FFDQuery.Params[LFor].DataType;
    if not FFDQuery.Params[LFor].IsNull then
      LParam.Value := FFDQuery.Params[LFor].Value;
  end;
end;

procedure TDriverQueryFireDAC._SyncParamsToFD(const ATarget: TFDQuery);
var
  LFor: Integer;
  LParams: TParams;
  LParam: TParam;
  LFDParam: TFDParam;
begin
  LParams := inherited _GetParams;
  for LFor := 0 to LParams.Count - 1 do
  begin
    LParam := LParams[LFor];
    LFDParam := ATarget.Params.FindParam(LParam.Name);
    if Assigned(LFDParam) then
    begin
      if LParam.ParamType <> ptUnknown then
        LFDParam.ParamType := LParam.ParamType;
      if LParam.DataType <> ftUnknown then
        LFDParam.DataType := LParam.DataType;
      if LParam.IsNull then
        LFDParam.Clear
      else
        LFDParam.Value := LParam.Value;
    end;
  end;
  _NormalizePgTypedParams(FDriver, ATarget);
end;

function TDriverQueryFireDAC._InternalExecuteQuery: IDBDataSet;
var
  LDataSet: TFDQuery;
  LTransaction: TFDTransaction;
  LParams: TParams;
  LHasMetadataCache: Boolean;
begin
  LDataSet := TFDQuery.Create(nil);
  LParams := nil;
  try
    if not Assigned(FFDQuery.Connection) then
      raise Exception.Create('Connection not assigned.');

    LTransaction := _GetTransactionActive;
    LDataSet.Connection := FFDQuery.Connection;
    if (LTransaction <> nil) and LTransaction.Active then
      LDataSet.Transaction := LTransaction;
    LDataSet.SQL.Text := FFDQuery.SQL.Text;

    LHasMetadataCache := False;
    LHasMetadataCache := _TryApplyMetadataCache(LDataSet.SQL.Text, LDataSet.FieldDefs);
    if FFetchOptions.Mode <> fmAll then
    begin
      LDataSet.FetchOptions.Mode := FireDAC.Stan.Option.TFDFetchMode(Ord(FFetchOptions.Mode));
      LDataSet.FetchOptions.RowsetSize := FFetchOptions.BatchSize;
      if FFetchOptions.Mode = fmOnDemand then
        LDataSet.FetchOptions.Unidirectional := True;
    end;

    try
      _SyncParamsToFD(LDataSet);
      if LDataSet.SQL.Text = '' then
        raise Exception.Create('SQL statement is empty. Cannot execute the query.');

      try
        if not LDataSet.Prepared then
          LDataSet.Prepare;
      except
        on E: Exception do
        begin
          _SetMonitorLog('Error preparing query', E.Message, LParams);
          raise;
        end;
      end;

      LDataSet.Open;

      if not LHasMetadataCache then
        _TrySaveMetadataCache(LDataSet.SQL.Text, LDataSet.FieldDefs);
      Result := TDriverDataSetFireDAC.Create(LDataSet, FMonitorCallback);
      Result.FetchingAll := (FFetchOptions.Mode = fmAll);
      LParams := LDataSet.AsParams;
    except
      on E: EDatabaseError do
      begin
        _SetMonitorLog(LDataSet.SQL.Text, E.Message, LParams);
        FreeAndNil(LDataSet);
        raise;
      end;
      on E: Exception do
      begin
        _SetMonitorLog('General error', E.Message, nil);
        FreeAndNil(LDataSet);
        raise;
      end;
    end;
  finally
    if Assigned(LDataSet) then
    begin
      if (not LDataSet.Active) and (LDataSet.SQL.Text <> '') then
      begin
        if Assigned(LDataSet.Transaction) then
          _SetMonitorLog(LDataSet.SQL.Text, LDataSet.Transaction.Name, LParams)
        else
          _SetMonitorLog(LDataSet.SQL.Text, '(no transaction)', LParams);
      end;
    end;
    if Assigned(LParams) then
    begin
      LParams.Clear;
      FreeAndNil(LParams);
    end;
  end;
end;

function TDriverQueryFireDAC.RowsAffected: UInt32;
begin
  Result := FRowsAffected;
end;

function TDriverQueryFireDAC._GetCommandText: String;
begin
  Result := FFDQuery.SQL.Text;
end;

function TDriverQueryFireDAC._GetParams: TParams;
begin
  Result := inherited _GetParams;
end;

function TDriverQueryFireDAC._GetTransactionActive: TFDTransaction;
begin
  Result := FDriverTransaction.TransactionActive as TFDTransaction;
end;

function TDriverQueryFireDAC.ParamByName(const AValue: string): TParam;
begin
  Result := (inherited _GetParams).ParamByName(AValue);
end;

procedure TDriverQueryFireDAC.Prepare;
begin
  _SyncParamsToFD(FFDQuery);
  FFDQuery.Prepare;
end;

procedure TDriverQueryFireDAC.Unprepare;
begin
  FFDQuery.Unprepare;
end;

procedure TDriverQueryFireDAC._SetCommandText(const ACommandText: String);
begin
  FFDQuery.SQL.Text := ACommandText;
  _SyncParamsFromFD;
end;

procedure TDriverQueryFireDAC._InternalExecuteDirect;
var
  LExeSQL: TFDQuery;
begin
  LExeSQL := TFDQuery.Create(nil);
  try
    LExeSQL.Connection := FFDQuery.Connection;
    LExeSQL.Transaction := _GetTransactionActive;
    LExeSQL.SQL.Text := FFDQuery.SQL.Text;

    _SyncParamsToFD(LExeSQL);

    LExeSQL.Prepare;
    LExeSQL.Execute;
    FRowsAffected := LExeSQL.RowsAffected;
  finally
    FreeAndNil(LExeSQL);
  end;
end;

{ TDriverDataSetFireDAC }

procedure TDriverDataSetFireDAC.ApplyUpdates;
begin
  FDataSet.ApplyUpdates;
end;

procedure TDriverDataSetFireDAC.CancelUpdates;
begin
  FDataSet.CancelUpdates;
end;

constructor TDriverDataSetFireDAC.Create(const ADataSet: TFDQuery;
  const AMonitorCallback: TMonitorProc);
begin
  inherited Create(ADataSet, AMonitorCallback);
end;


function TDriverDataSetFireDAC.IsCachedUpdates: Boolean;
begin
  Result := FDataSet.CachedUpdates;
end;

function TDriverDataSetFireDAC.IsReadOnly: Boolean;
begin
  Result := FDataSet.UpdateOptions.ReadOnly;
end;

function TDriverDataSetFireDAC.IsUniDirectional: Boolean;
begin
  Result := FDataSet.IsUniDirectional;
end;

procedure TDriverDataSetFireDAC.Open;
var
  LParams: TParams;
  LTxnName: string;
begin
  LParams := nil;
  try
    inherited Open;
    LParams := FDataSet.AsParams;
  finally
    // An autonomous read (no active shared transaction) leaves FDataSet.Transaction
    // nil — FireDAC self-manages the statement. Guard the monitor-log against the nil
    // deref (FDataSet.Transaction.Name => "Read of address 00000008"); mirrors the
    // same nil-transaction guard already used in _InternalExecuteQuery.
    if Assigned(FDataSet.Transaction) then
      LTxnName := FDataSet.Transaction.Name
    else
      LTxnName := '(no transaction)';
    _SetMonitorLog(FDataSet.SQL.Text, LTxnName, LParams);
    if Assigned(LParams) then
    begin
      LParams.Clear;
      FreeAndNil(LParams);
    end;
  end;
end;

function TDriverDataSetFireDAC.RowsAffected: UInt32;
begin
  Result := FDataSet.RowsAffected;
end;

function TDriverDataSetFireDAC._GetCommandText: String;
begin
  Result := FDataSet.SQL.Text;
end;

procedure TDriverDataSetFireDAC._SetCachedUpdates(const Value: Boolean);
begin
  FDataSet.CachedUpdates := Value;
end;

procedure TDriverDataSetFireDAC._SetCommandText(const ACommandText: String);
begin
  if FDataSet.Active then
    Exit;
  FDataSet.SQL.Text := ACommandText;
end;

procedure TDriverDataSetFireDAC._SetReadOnly(const Value: Boolean);
begin
  FDataSet.UpdateOptions.ReadOnly := Value;
end;

procedure TDriverDataSetFireDAC._SetUniDirectional(const Value: Boolean);
begin
  FDataSet.FetchOptions.Unidirectional := Value;
end;

procedure TDriverDataSetFireDAC._SetFetchOptions(const Value: TFetchOptions);
begin
  inherited _SetFetchOptions(Value);
  FDataSet.FetchOptions.Mode := FireDAC.Stan.Option.TFDFetchMode(Ord(Value.Mode));
  FDataSet.FetchOptions.RowsetSize := Value.BatchSize;
  if Value.Mode = fmOnDemand then
    FDataSet.FetchOptions.Unidirectional := True;
end;

end.


