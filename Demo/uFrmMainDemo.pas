unit uFrmMainDemo;

interface

uses
  Winapi.Windows,
  Winapi.Messages,
  System.SysUtils,
  System.Classes,
  System.Generics.Collections,
  System.UITypes,
  System.Math,
  System.IOUtils,
  System.IniFiles,
  System.Threading,
  Vcl.Graphics,
  Vcl.Controls,
  Vcl.Forms,
  Vcl.Dialogs,
  Vcl.Clipbrd,
  Vcl.Menus,
  Vcl.StdCtrls,
  Vcl.ExtCtrls,
  FireDAC.VCLUI.Wait,
  uTokensTokenIntegraIA.LLM,
  uTokensTokenIntegraIA.Firebird,
  uTokensTokenIntegraIA.HttpServer,
  uFrmWebLocalhostDemo;

type
  TFrmMainDemo = class(TForm)
    pnlTop: TPanel;
    lblApiKey: TLabel;
    lblModel: TLabel;
    lblBanco: TLabel;
    lblDbUser: TLabel;
    lblDbPass: TLabel;
    lblMaxRows: TLabel;
    lblPortaHttp: TLabel;
    lblEndpointUrl: TLabel;
    lblPergunta: TLabel;
    edtApiKey: TEdit;
    cbxModel: TComboBox;
    chkStream: TCheckBox;
    chkDebug: TCheckBox;
    cbxTipoBanco: TComboBox;
    edtBanco: TEdit;
    edtDbUser: TEdit;
    edtDbPass: TEdit;
    btnTestarBanco: TButton;
    chkUsarBanco: TCheckBox;
    edtMaxRows: TEdit;
    edtPortaHttp: TEdit;
    btnToggleHttp: TButton;
    btnWebLocalhost: TButton;
    edtEndpointUrl: TEdit;
    pnlFirewallStatus: TPanel;
    lblFirewallStatus: TLabel;
    edtPergunta: TEdit;
    btnEnviar: TButton;
    btnParar: TButton;
    btnLimpar: TButton;
    pnlClient: TPanel;
    splDebug: TSplitter;
    mmoResposta: TMemo;
    pnlDebug: TPanel;
    pnlDebugHeader: TPanel;
    lblDebugTitle: TLabel;
    btnCopiarDebug: TButton;
    btnLimparDebug: TButton;
    mmoDebug: TMemo;
    pnlStatus: TPanel;
    lblStatus: TLabel;
    trayIcon: TTrayIcon;
    pmTray: TPopupMenu;
    miRestaurar: TMenuItem;
    miAbrirWebLocalhost: TMenuItem;
    miAlternarApiTray: TMenuItem;
    miSepTray: TMenuItem;
    miPararESair: TMenuItem;
    procedure FormCreate(Sender: TObject);
    procedure FormDestroy(Sender: TObject);
    procedure FormCloseQuery(Sender: TObject; var CanClose: Boolean);
    procedure ConfigControlChange(Sender: TObject);
    procedure ConfigFieldExit(Sender: TObject);
    procedure chkDebugClick(Sender: TObject);
    procedure cbxModelDropDown(Sender: TObject);
    procedure cbxModelSelect(Sender: TObject);
    procedure cbxTipoBancoSelect(Sender: TObject);
    procedure btnToggleHttpClick(Sender: TObject);
    procedure btnWebLocalhostClick(Sender: TObject);
    procedure FirewallStatusClick(Sender: TObject);
    procedure btnTestarBancoClick(Sender: TObject);
    procedure btnEnviarClick(Sender: TObject);
    procedure btnPararClick(Sender: TObject);
    procedure btnLimparClick(Sender: TObject);
    procedure btnCopiarDebugClick(Sender: TObject);
    procedure btnLimparDebugClick(Sender: TObject);
    procedure edtPerguntaKeyPress(Sender: TObject; var Key: Char);
    procedure trayIconDblClick(Sender: TObject);
    procedure miRestaurarClick(Sender: TObject);
    procedure miPararESairClick(Sender: TObject);
  private
    FLLM: TTokensTokenLLMClient;
    FFBAgent: TTokensTokenFirebirdAIAgent;
    FHttpServer: TTokensTokenIAHttpServer;
    FFrmWebLocalhost: TFrmWebLocalhostDemo;
    FCurrentDriver: TTokensTokenDbDriver;
    FFirebirdBancoProfile: string;
    FFirebirdUserProfile: string;
    FFirebirdPassProfile: string;
    FFirebirdVendorLib: string;
    FMySQLBancoProfile: string;
    FMySQLUserProfile: string;
    FMySQLPassProfile: string;
    FMySQLVendorLib: string;
    FPostgreSQLBancoProfile: string;
    FPostgreSQLUserProfile: string;
    FPostgreSQLPassProfile: string;
    FPostgreSQLVendorLib: string;
    FSQLServerBancoProfile: string;
    FSQLServerUserProfile: string;
    FSQLServerPassProfile: string;
    FSQLServerVendorLib: string;
    FLastDbSignature: string;
    FLastDbSchemaSignature: string;
    FLastSavedTipoBanco: string;
    FLastSavedApiKey: string;
    FLastSavedModel: string;
    FLastSavedBanco: string;
    FLastSavedDbUser: string;
    FLastSavedDbPass: string;
    FLastSavedMaxRows: string;
    FLastSavedPorta: string;
    FLastSavedDebug: Boolean;
    FVendorLib: string;
    FMaxQueryRows: Integer;
    FLoadedModelsApiKey: string;
    FLastModelsFetchTick: UInt64;
    FLastFirewallResult: TTokensTokenFirewallPortCheckResult;
    FLoadingConfig: Boolean;
    FBusy: Boolean;
    FCancelRequested: Boolean;
    FClosing: Boolean;
    FWindowsShuttingDown: Boolean;

    procedure WMQueryEndSession(var Msg: TWMQueryEndSession); message WM_QUERYENDSESSION;
    procedure MinimizeToTray;
    procedure RestoreFromTray;

    function GetExeDisplayName: string;
    function GetSelectedDbDriver: TTokensTokenDbDriver;
    procedure SetSelectedDbDriver(ADriver: TTokensTokenDbDriver);
    procedure UpdateDatabaseDriverUiLabels;
    procedure PurgeAllCachesAndSessionsOnDatabaseChange(const AReason: string);
    procedure UpdateWindowCaption(const ADbVersion: string = '');
    function GetSelectedModel: string;
    procedure SetSelectedModel(const AModel: string);
    function GetIniFilePath: string;
    function FindSeedIniFilePath(const ATargetIniPath: string): string;
    function HasUnsavedConfigChanges: Boolean;
    procedure LoadConfigFromIni;
    procedure SaveConfigToIni;
    function DetectDefaultFdbPath: string;
    function BuildCurrentDbConfig: TTokensTokenFirebirdConfig;
    procedure ApplyDbConfigIfChanged;
    procedure SyncHttpServerConfig;
    function VerifyFirewallForPort(APort: Integer;
      ALogToDebug: Boolean = True): TTokensTokenFirewallPortCheckResult;
    procedure UpdateFirewallUiBadge(const ACheck: TTokensTokenFirewallPortCheckResult);
    procedure StartHttpApi;
    procedure StopHttpApi;
    procedure UpdateHttpUiState;
    procedure HandleHttpRequestStart(const ARemoteIP, APrompt: string);
    procedure HandleHttpRequestFinish(const AInfo: TTokensTokenHttpExchangeInfo);
    procedure HandleHttpContextMirrored(const ARemoteIP, APromptSystem: string;
      AArticleCount: Integer);
    procedure HandleHttpDebugLog(const ARemoteIP: string;
      AKind: TTokensTokenFBAgentDebugKind; const ATitle, ADetails: string);
    function DescribeMirroredContext: string;

    procedure UpdateDebugUiState;
    class function DebugKindToTag(AKind: TTokensTokenFBAgentDebugKind): string; static;
    procedure AppendDebugEntry(AKind: TTokensTokenFBAgentDebugKind;
      const ATitle, ADetails: string);
    procedure LogDebug(AKind: TTokensTokenFBAgentDebugKind;
      const ATitle: string; const ADetails: string = '');

    procedure SetBusyState(ABusy: Boolean; const AStatusText: string = '');
    procedure AppendToMemo(const AText: string);
    procedure TruncateMemoTo(APos: Integer);
    procedure EnviarPergunta;
  public
  end;

var
  FrmMainDemo: TFrmMainDemo;

implementation

{$R *.dfm}

const
  INI_SECTION_CONFIG        = 'Configuracao';
  INI_KEY_API_KEY           = 'ApiKey';
  INI_KEY_MODELO            = 'Modelo';
  INI_KEY_TIPO_BANCO        = 'TipoBanco';
  INI_KEY_BANCO             = 'Banco';
  INI_KEY_DB_USER           = 'DbUser';
  INI_KEY_DB_PASS           = 'DbPass';
  INI_KEY_VENDOR_LIB        = 'VendorLib';
  INI_KEY_FB_BANCO          = 'FirebirdBanco';
  INI_KEY_FB_USER           = 'FirebirdUser';
  INI_KEY_FB_PASS           = 'FirebirdPass';
  INI_KEY_FB_VENDOR_LIB     = 'FirebirdVendorLib';
  INI_KEY_MYSQL_BANCO       = 'MySQLBanco';
  INI_KEY_MYSQL_USER        = 'MySQLUser';
  INI_KEY_MYSQL_PASS        = 'MySQLPass';
  INI_KEY_MYSQL_VENDOR_LIB  = 'MySQLVendorLib';
  INI_KEY_PG_BANCO          = 'PostgreSQLBanco';
  INI_KEY_PG_USER           = 'PostgreSQLUser';
  INI_KEY_PG_PASS           = 'PostgreSQLPass';
  INI_KEY_PG_VENDOR_LIB     = 'PostgreSQLVendorLib';
  INI_KEY_MSSQL_BANCO       = 'SQLServerBanco';
  INI_KEY_MSSQL_USER        = 'SQLServerUser';
  INI_KEY_MSSQL_PASS        = 'SQLServerPass';
  INI_KEY_MSSQL_VENDOR_LIB  = 'SQLServerVendorLib';
  INI_KEY_MAX_ROWS          = 'MaxQueryRows';
  INI_KEY_PORTA             = 'Porta';
  INI_KEY_DEBUG             = 'Debug';

  DEMO_DEFAULT_REGRAS_PROMPTSYSTEM =
    'Você é um agente inteligente de gestão empresarial que atua como um verdadeiro ' +
    'Gerente Geral de uma empresa do comércio varejista. ' +
    'Sua função é pesquisar e cruzar dados reais diretamente no banco de dados da empresa ' +
    'para responder consultas gerenciais e montar gráficos, comparativos entre períodos, ' +
    'balanços e análises de fluxos (fluxo de caixa, vendas, faturamento, estoque, compras, ' +
    'contas a pagar e a receber). ' +
    'Apresente sempre respostas claras, objetivas e orientadas à tomada de decisão no varejo, ' +
    'destacando indicadores relevantes, variações e oportunidades para o negócio.';

function TFrmMainDemo.GetExeDisplayName: string;
begin
  Result := ChangeFileExt(ExtractFileName(ParamStr(0)), '').Trim;
  if Result = '' then
    Result := 'TokensToken Integra IA';
end;

function TFrmMainDemo.GetSelectedDbDriver: TTokensTokenDbDriver;
begin
  if Assigned(cbxTipoBanco) then
  begin
    case cbxTipoBanco.ItemIndex of
      1: Result := dbdMySQL;
      2: Result := dbdPostgreSQL;
      3: Result := dbdSQLServer;
    else
      Result := TTokensTokenFirebirdAIAgent.ParseDbDriver(cbxTipoBanco.Text, dbdFirebird);
    end;
  end
  else
    Result := FCurrentDriver;
end;

procedure TFrmMainDemo.SetSelectedDbDriver(ADriver: TTokensTokenDbDriver);
begin
  FCurrentDriver := ADriver;
  if Assigned(cbxTipoBanco) then
  begin
    case ADriver of
      dbdMySQL:      cbxTipoBanco.ItemIndex := 1;
      dbdPostgreSQL: cbxTipoBanco.ItemIndex := 2;
      dbdSQLServer:  cbxTipoBanco.ItemIndex := 3;
    else
      cbxTipoBanco.ItemIndex := 0;
    end;
  end;
  UpdateDatabaseDriverUiLabels;
end;

procedure TFrmMainDemo.UpdateDatabaseDriverUiLabels;
begin
  case GetSelectedDbDriver of
    dbdMySQL:
      begin
        edtBanco.TextHint := 'localhost:3306/nome_banco';
        edtBanco.Hint := 'Formatos aceitos: localhost:3306/meu_banco | 192.168.0.10/3306:meu_banco | meu_banco';
        edtDbUser.TextHint := '';
        chkUsarBanco.Caption := 'Usar MySQL';
      end;
    dbdPostgreSQL:
      begin
        edtBanco.TextHint := 'localhost:5432/nome_banco';
        edtBanco.Hint := 'Formatos aceitos: localhost:5432/meu_banco | 192.168.0.10/5432:meu_banco | meu_banco';
        edtDbUser.TextHint := '';
        chkUsarBanco.Caption := 'Usar PostgreSQL';
      end;
    dbdSQLServer:
      begin
        edtBanco.TextHint := '(localdb)\MSSQLLocalDB/BANCO_TESTE_ACBR';
        edtBanco.Hint := 'Formatos: (localdb)\MSSQLLocalDB/meu_banco | localhost\SQLEXPRESS/meu_banco | 192.168.0.10:1433/meu_banco (User vazio = Windows Auth)';
        edtDbUser.TextHint := '(Windows)';
        chkUsarBanco.Caption := 'Usar SQL Server';
      end;
  else
    edtBanco.TextHint := 'localhost:C:\Caminho\TokensToken.FDB';
    edtBanco.Hint := 'Formatos aceitos: localhost:C:\Pasta\Banco.FDB | 192.168.0.10/3050:D:\Banco.FDB';
    edtDbUser.TextHint := '';
    chkUsarBanco.Caption := 'Usar Firebird';
  end;
  edtBanco.ShowHint := True;
end;

procedure TFrmMainDemo.PurgeAllCachesAndSessionsOnDatabaseChange(const AReason: string);
begin
  if Assigned(FFBAgent) then
  begin
    FFBAgent.Disconnect;
    FFBAgent.ClearConversation;
  end;
  if Assigned(FLLM) then
  begin
    FLLM.ClearHistory;
    FLLM.ConversationSummary := '';
  end;
  if Assigned(FHttpServer) then
  begin
    FHttpServer.ClearAllSessions;
    FHttpServer.SetDetectedFirebirdVersion('');
  end;
  if Assigned(mmoResposta) then
    mmoResposta.Clear;
  if Assigned(FFrmWebLocalhost) and FFrmWebLocalhost.Visible then
    FFrmWebLocalhost.btnReloadPageClick(nil);

  LogDebug(adkSystem,
    'Troca de banco detectada -> caches, histórico e sessões limpos para evitar conflitos',
    AReason);
end;

procedure TFrmMainDemo.UpdateWindowCaption(const ADbVersion: string);
var
  LDbName, LDbPart: string;
begin
  LDbName := TTokensTokenFirebirdAIAgent.DbDriverToDisplayName(GetSelectedDbDriver);
  if ADbVersion.Trim <> '' then
    LDbPart := LDbName + ' ' + ADbVersion.Trim
  else
    LDbPart := LDbName;
  Caption := Format('TokensToken Integra IA [%s] - Chat LLM + %s + API HTTP',
    [GetExeDisplayName, LDbPart]);
end;

function TFrmMainDemo.GetSelectedModel: string;
begin
  Result := Trim(cbxModel.Text);
end;

procedure TFrmMainDemo.SetSelectedModel(const AModel: string);
var
  LClean: string;
  LIdx: Integer;
begin
  LClean := Trim(AModel);
  if LClean = '' then
    Exit;

  LIdx := cbxModel.Items.IndexOf(LClean);
  if LIdx < 0 then
    LIdx := cbxModel.Items.Add(LClean);
  cbxModel.ItemIndex := LIdx;
end;

function TFrmMainDemo.GetIniFilePath: string;
begin
  Result := ChangeFileExt(ParamStr(0), '.ini');
end;

function TFrmMainDemo.FindSeedIniFilePath(const ATargetIniPath: string): string;
var
  LAppDir, LCandidate, LFile: string;
  LIniFiles, LValidInis: TArray<string>;
  LValidList: TList<string>;
  LTestIni: TIniFile;
begin
  Result := '';
  LAppDir := IncludeTrailingPathDelimiter(ExtractFilePath(ParamStr(0)));

  for LCandidate in [LAppDir + 'config.ini', LAppDir + 'TokensTokenIntegraIA.ini',
                     LAppDir + 'TokensTokenIntegraIADemo.ini'] do
  begin
    if (not SameText(LCandidate, ATargetIniPath)) and TFile.Exists(LCandidate) then
      Exit(LCandidate);
  end;

  try
    LIniFiles := TDirectory.GetFiles(LAppDir, '*.ini');
    LValidList := TList<string>.Create;
    try
      for LFile in LIniFiles do
      begin
        if SameText(LFile, ATargetIniPath) then
          Continue;
        LTestIni := TIniFile.Create(LFile);
        try
          if LTestIni.SectionExists(INI_SECTION_CONFIG) then
            LValidList.Add(LFile);
        finally
          LTestIni.Free;
        end;
      end;
      LValidInis := LValidList.ToArray;
      if Length(LValidInis) = 1 then
        Result := LValidInis[0];
    finally
      LValidList.Free;
    end;
  except
    Result := '';
  end;
end;

function TFrmMainDemo.HasUnsavedConfigChanges: Boolean;
begin
  Result :=
    (TTokensTokenFirebirdAIAgent.DbDriverToDisplayName(GetSelectedDbDriver) <> FLastSavedTipoBanco) or
    (Trim(edtApiKey.Text) <> FLastSavedApiKey) or
    (GetSelectedModel <> FLastSavedModel) or
    (Trim(edtBanco.Text) <> FLastSavedBanco) or
    (Trim(edtDbUser.Text) <> FLastSavedDbUser) or
    (edtDbPass.Text <> FLastSavedDbPass) or
    (Trim(edtMaxRows.Text) <> FLastSavedMaxRows) or
    (Trim(edtPortaHttp.Text) <> FLastSavedPorta) or
    (chkDebug.Checked <> FLastSavedDebug);
end;

procedure TFrmMainDemo.LoadConfigFromIni;
var
  LIniPath, LReadIniPath, LDefaultBanco, LApiKey, LModel, LTipoBancoStr, LBanco, LDbUser, LDbPass, LPortaStr: string;
  LPorta: Integer;
  LDriver: TTokensTokenDbDriver;
  LIni: TIniFile;
  LPrecisaSalvar, LDebugAtivo: Boolean;
begin
  FLoadingConfig := True;
  try
    LIniPath := GetIniFilePath;
    LDefaultBanco := DetectDefaultFdbPath;
    LPrecisaSalvar := not TFile.Exists(LIniPath);
    LReadIniPath := LIniPath;
    if LPrecisaSalvar then
    begin
      LReadIniPath := FindSeedIniFilePath(LIniPath);
      if LReadIniPath = '' then
        LReadIniPath := LIniPath;
    end;

    LIni := TIniFile.Create(LReadIniPath);
    try
      LApiKey := Trim(LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_API_KEY, ''));
      LModel := Trim(LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_MODELO, ''));
      LTipoBancoStr := Trim(LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_TIPO_BANCO, 'Firebird'));
      LDriver := TTokensTokenFirebirdAIAgent.ParseDbDriver(LTipoBancoStr, dbdFirebird);

      LBanco := Trim(LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_BANCO, ''));
      LDbUser := Trim(LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_DB_USER, ''));
      LDbPass := LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_DB_PASS, '');
      FVendorLib := Trim(LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_VENDOR_LIB, ''));

      FFirebirdBancoProfile := Trim(LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_FB_BANCO, ''));
      FFirebirdUserProfile := Trim(LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_FB_USER, ''));
      FFirebirdPassProfile := LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_FB_PASS, '');
      FFirebirdVendorLib := Trim(LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_FB_VENDOR_LIB, ''));

      FMySQLBancoProfile := Trim(LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_MYSQL_BANCO, ''));
      FMySQLUserProfile := Trim(LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_MYSQL_USER, ''));
      FMySQLPassProfile := LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_MYSQL_PASS, '');
      FMySQLVendorLib := Trim(LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_MYSQL_VENDOR_LIB, ''));

      FPostgreSQLBancoProfile := Trim(LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_PG_BANCO, ''));
      FPostgreSQLUserProfile := Trim(LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_PG_USER, ''));
      FPostgreSQLPassProfile := LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_PG_PASS, '');
      FPostgreSQLVendorLib := Trim(LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_PG_VENDOR_LIB, ''));

      FSQLServerBancoProfile := Trim(LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_MSSQL_BANCO, ''));
      FSQLServerUserProfile := Trim(LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_MSSQL_USER, ''));
      FSQLServerPassProfile := LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_MSSQL_PASS, '');
      FSQLServerVendorLib := Trim(LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_MSSQL_VENDOR_LIB, ''));

      case LDriver of
        dbdMySQL:
          begin
            if FMySQLBancoProfile = '' then FMySQLBancoProfile := LBanco;
            if FMySQLUserProfile = '' then FMySQLUserProfile := LDbUser;
            if FMySQLPassProfile = '' then FMySQLPassProfile := LDbPass;
            if FMySQLVendorLib = '' then FMySQLVendorLib := FVendorLib;
            FVendorLib := FMySQLVendorLib;
          end;
        dbdPostgreSQL:
          begin
            if FPostgreSQLBancoProfile = '' then FPostgreSQLBancoProfile := LBanco;
            if FPostgreSQLUserProfile = '' then FPostgreSQLUserProfile := LDbUser;
            if FPostgreSQLPassProfile = '' then FPostgreSQLPassProfile := LDbPass;
            if FPostgreSQLVendorLib = '' then FPostgreSQLVendorLib := FVendorLib;
            FVendorLib := FPostgreSQLVendorLib;
          end;
        dbdSQLServer:
          begin
            if FSQLServerBancoProfile = '' then FSQLServerBancoProfile := LBanco;
            if (FSQLServerUserProfile = '') and (LDbUser <> '') then FSQLServerUserProfile := LDbUser;
            if FSQLServerPassProfile = '' then FSQLServerPassProfile := LDbPass;
            if FSQLServerVendorLib = '' then FSQLServerVendorLib := FVendorLib;
            FVendorLib := FSQLServerVendorLib;
          end;
      else
        if FFirebirdBancoProfile = '' then FFirebirdBancoProfile := LBanco;
        if FFirebirdUserProfile = '' then FFirebirdUserProfile := LDbUser;
        if FFirebirdPassProfile = '' then FFirebirdPassProfile := LDbPass;
        if FFirebirdVendorLib = '' then FFirebirdVendorLib := FVendorLib;
        FVendorLib := FFirebirdVendorLib;
      end;

      if LIni.ValueExists(INI_SECTION_CONFIG, INI_KEY_MAX_ROWS) then
      begin
        FMaxQueryRows := LIni.ReadInteger(INI_SECTION_CONFIG, INI_KEY_MAX_ROWS,
          TOKENSTOKEN_FB_DEFAULT_MAX_QUERY_ROWS);
        if FMaxQueryRows <= 0 then
        begin
          FMaxQueryRows := TOKENSTOKEN_FB_DEFAULT_MAX_QUERY_ROWS;
          LPrecisaSalvar := True;
        end;
      end
      else
      begin
        FMaxQueryRows := StrToIntDef(Trim(edtMaxRows.Text), TOKENSTOKEN_FB_DEFAULT_MAX_QUERY_ROWS);
        if FMaxQueryRows <= 0 then
          FMaxQueryRows := TOKENSTOKEN_FB_DEFAULT_MAX_QUERY_ROWS;
        LPrecisaSalvar := True;
      end;
      LPortaStr := Trim(LIni.ReadString(INI_SECTION_CONFIG, INI_KEY_PORTA, ''));
      if LIni.ValueExists(INI_SECTION_CONFIG, INI_KEY_DEBUG) then
        LDebugAtivo := LIni.ReadBool(INI_SECTION_CONFIG, INI_KEY_DEBUG, True)
      else
      begin
        LDebugAtivo := True;
        LPrecisaSalvar := True;
      end;
    finally
      LIni.Free;
    end;

    if LApiKey = '' then
    begin
      LApiKey := Trim(edtApiKey.Text);
      if (LApiKey = '') and Assigned(FLLM) then
        LApiKey := Trim(FLLM.ApiKey);
      if LApiKey <> '' then
        LPrecisaSalvar := True;
    end;

    if LModel = '' then
    begin
      LModel := GetSelectedModel;
      if (LModel = '') and Assigned(FLLM) then
        LModel := Trim(FLLM.Model);
      if LModel = '' then
        LModel := TOKENSTOKEN_DEFAULT_MODEL;
      LPrecisaSalvar := True;
    end;

    case LDriver of
      dbdMySQL:
        begin
          if LBanco = '' then
          begin
            if FMySQLBancoProfile <> '' then
              LBanco := FMySQLBancoProfile
            else
              LBanco := 'localhost:3306/meu_banco';
            LPrecisaSalvar := True;
          end;
          if LDbUser = '' then
          begin
            if FMySQLUserProfile <> '' then
              LDbUser := FMySQLUserProfile
            else
              LDbUser := TOKENSTOKEN_MYSQL_DEFAULT_USER;
            LPrecisaSalvar := True;
          end;
          FMySQLBancoProfile := LBanco;
          FMySQLUserProfile := LDbUser;
          FMySQLPassProfile := LDbPass;
        end;
      dbdPostgreSQL:
        begin
          if LBanco = '' then
          begin
            if FPostgreSQLBancoProfile <> '' then
              LBanco := FPostgreSQLBancoProfile
            else
              LBanco := 'localhost:5432/meu_banco';
            LPrecisaSalvar := True;
          end;
          if LDbUser = '' then
          begin
            if FPostgreSQLUserProfile <> '' then
              LDbUser := FPostgreSQLUserProfile
            else
              LDbUser := TOKENSTOKEN_PG_DEFAULT_USER;
            LPrecisaSalvar := True;
          end;
          FPostgreSQLBancoProfile := LBanco;
          FPostgreSQLUserProfile := LDbUser;
          FPostgreSQLPassProfile := LDbPass;
        end;
      dbdSQLServer:
        begin
          if LBanco = '' then
          begin
            if FSQLServerBancoProfile <> '' then
              LBanco := FSQLServerBancoProfile
            else
              LBanco := '(localdb)\MSSQLLocalDB/BANCO_TESTE_ACBR';
            LPrecisaSalvar := True;
          end;
          if (LDbUser = '') and (FSQLServerUserProfile <> '') then
            LDbUser := FSQLServerUserProfile;
          FSQLServerBancoProfile := LBanco;
          FSQLServerUserProfile := LDbUser;
          FSQLServerPassProfile := LDbPass;
        end;
    else
      if LBanco = '' then
      begin
        if FFirebirdBancoProfile <> '' then
          LBanco := FFirebirdBancoProfile
        else
          LBanco := LDefaultBanco;
        LPrecisaSalvar := True;
      end;
      if LDbUser = '' then
      begin
        LDbUser := Trim(edtDbUser.Text);
        if LDbUser = '' then
          LDbUser := TOKENSTOKEN_FB_DEFAULT_USER;
        LPrecisaSalvar := True;
      end;
      if LDbPass = '' then
      begin
        LDbPass := edtDbPass.Text;
        if LDbPass = '' then
          LDbPass := TOKENSTOKEN_FB_DEFAULT_PASS;
        LPrecisaSalvar := True;
      end;
      FFirebirdBancoProfile := LBanco;
      FFirebirdUserProfile := LDbUser;
      FFirebirdPassProfile := LDbPass;
    end;

    if FFirebirdBancoProfile = '' then
      FFirebirdBancoProfile := LDefaultBanco;
    if FFirebirdUserProfile = '' then
      FFirebirdUserProfile := TOKENSTOKEN_FB_DEFAULT_USER;
    if FFirebirdPassProfile = '' then
      FFirebirdPassProfile := TOKENSTOKEN_FB_DEFAULT_PASS;

    if FMySQLBancoProfile = '' then
      FMySQLBancoProfile := 'localhost:3306/meu_banco';
    if FMySQLUserProfile = '' then
      FMySQLUserProfile := TOKENSTOKEN_MYSQL_DEFAULT_USER;

    if FPostgreSQLBancoProfile = '' then
      FPostgreSQLBancoProfile := 'localhost:5432/meu_banco';
    if FPostgreSQLUserProfile = '' then
      FPostgreSQLUserProfile := TOKENSTOKEN_PG_DEFAULT_USER;

    if FSQLServerBancoProfile = '' then
      FSQLServerBancoProfile := '(localdb)\MSSQLLocalDB/BANCO_TESTE_ACBR';

    LPorta := StrToIntDef(LPortaStr, 0);
    if (LPorta <= 0) or (LPorta > 65535) then
    begin
      LPorta := StrToIntDef(Trim(edtPortaHttp.Text), TOKENSTOKEN_DEFAULT_HTTP_PORT);
      if (LPorta <= 0) or (LPorta > 65535) then
        LPorta := TOKENSTOKEN_DEFAULT_HTTP_PORT;
      LPortaStr := IntToStr(LPorta);
      LPrecisaSalvar := True;
    end
    else
      LPortaStr := IntToStr(LPorta);

    SetSelectedDbDriver(LDriver);
    edtApiKey.Text := LApiKey;
    SetSelectedModel(LModel);
    edtBanco.Text := LBanco;
    edtDbUser.Text := LDbUser;
    edtDbPass.Text := LDbPass;
    edtMaxRows.Text := IntToStr(FMaxQueryRows);
    edtPortaHttp.Text := LPortaStr;
    chkDebug.Checked := LDebugAtivo;

    if Assigned(FLLM) then
    begin
      FLLM.ApiKey := LApiKey;
      FLLM.Model := LModel;
    end;
    if Assigned(FFBAgent) then
    begin
      FFBAgent.MaxQueryRows := FMaxQueryRows;
      FFBAgent.MaxFieldTextLength := TOKENSTOKEN_FB_DEFAULT_MAX_FIELD_TEXT_LEN;
    end;

    FLastSavedTipoBanco := TTokensTokenFirebirdAIAgent.DbDriverToDisplayName(LDriver);
    FLastSavedApiKey := LApiKey;
    FLastSavedModel := LModel;
    FLastSavedBanco := LBanco;
    FLastSavedDbUser := LDbUser;
    FLastSavedDbPass := LDbPass;
    FLastSavedMaxRows := IntToStr(FMaxQueryRows);
    FLastSavedPorta := LPortaStr;
    FLastSavedDebug := LDebugAtivo;

    if LPrecisaSalvar then
      SaveConfigToIni;
  finally
    FLoadingConfig := False;
  end;
end;

procedure TFrmMainDemo.SaveConfigToIni;
var
  LIni: TIniFile;
  LApiKey, LModel, LTipoStr, LBanco, LDbUser, LDbPass, LPortaStr: string;
  LPorta, LMaxRows: Integer;
  LDriver: TTokensTokenDbDriver;
begin
  LDriver := GetSelectedDbDriver;
  LTipoStr := TTokensTokenFirebirdAIAgent.DbDriverToDisplayName(LDriver);
  LApiKey := Trim(edtApiKey.Text);
  LModel := GetSelectedModel;
  LBanco := Trim(edtBanco.Text);
  LDbUser := Trim(edtDbUser.Text);
  LDbPass := edtDbPass.Text;
  LMaxRows := StrToIntDef(Trim(edtMaxRows.Text), 0);
  LPortaStr := Trim(edtPortaHttp.Text);
  LPorta := StrToIntDef(LPortaStr, 0);

  case LDriver of
    dbdMySQL:
      begin
        if LBanco <> '' then FMySQLBancoProfile := LBanco;
        if LDbUser <> '' then FMySQLUserProfile := LDbUser;
        FMySQLPassProfile := LDbPass;
      end;
    dbdPostgreSQL:
      begin
        if LBanco <> '' then FPostgreSQLBancoProfile := LBanco;
        if LDbUser <> '' then FPostgreSQLUserProfile := LDbUser;
        FPostgreSQLPassProfile := LDbPass;
      end;
    dbdSQLServer:
      begin
        if LBanco <> '' then FSQLServerBancoProfile := LBanco;
        FSQLServerUserProfile := LDbUser;
        FSQLServerPassProfile := LDbPass;
      end;
  else
    if LBanco <> '' then FFirebirdBancoProfile := LBanco;
    if LDbUser <> '' then FFirebirdUserProfile := LDbUser;
    if LDbPass <> '' then FFirebirdPassProfile := LDbPass;
  end;

  try
    LIni := TIniFile.Create(GetIniFilePath);
    try
      LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_TIPO_BANCO, LTipoStr);
      FLastSavedTipoBanco := LTipoStr;

      if LApiKey <> '' then
      begin
        LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_API_KEY, LApiKey);
        FLastSavedApiKey := LApiKey;
      end;

      if LModel <> '' then
      begin
        LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_MODELO, LModel);
        FLastSavedModel := LModel;
      end;

      if LBanco <> '' then
      begin
        LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_BANCO, LBanco);
        FLastSavedBanco := LBanco;
      end;

      if (LDbUser <> '') or (LDriver = dbdSQLServer) then
      begin
        LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_DB_USER, LDbUser);
        FLastSavedDbUser := LDbUser;
      end;

      LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_DB_PASS, LDbPass);
      FLastSavedDbPass := LDbPass;

      if FFirebirdBancoProfile <> '' then
        LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_FB_BANCO, FFirebirdBancoProfile);
      if FFirebirdUserProfile <> '' then
        LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_FB_USER, FFirebirdUserProfile);
      if FFirebirdPassProfile <> '' then
        LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_FB_PASS, FFirebirdPassProfile);
      if FFirebirdVendorLib <> '' then
        LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_FB_VENDOR_LIB, FFirebirdVendorLib);

      if FMySQLBancoProfile <> '' then
        LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_MYSQL_BANCO, FMySQLBancoProfile);
      if FMySQLUserProfile <> '' then
        LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_MYSQL_USER, FMySQLUserProfile);
      LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_MYSQL_PASS, FMySQLPassProfile);
      if FMySQLVendorLib <> '' then
        LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_MYSQL_VENDOR_LIB, FMySQLVendorLib);

      if FPostgreSQLBancoProfile <> '' then
        LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_PG_BANCO, FPostgreSQLBancoProfile);
      if FPostgreSQLUserProfile <> '' then
        LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_PG_USER, FPostgreSQLUserProfile);
      LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_PG_PASS, FPostgreSQLPassProfile);
      if FPostgreSQLVendorLib <> '' then
        LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_PG_VENDOR_LIB, FPostgreSQLVendorLib);

      if FSQLServerBancoProfile <> '' then
        LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_MSSQL_BANCO, FSQLServerBancoProfile);
      LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_MSSQL_USER, FSQLServerUserProfile);
      LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_MSSQL_PASS, FSQLServerPassProfile);
      if FSQLServerVendorLib <> '' then
        LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_MSSQL_VENDOR_LIB, FSQLServerVendorLib);

      if FVendorLib <> '' then
        LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_VENDOR_LIB, FVendorLib);

      if LMaxRows > 0 then
      begin
        FMaxQueryRows := LMaxRows;
        LIni.WriteInteger(INI_SECTION_CONFIG, INI_KEY_MAX_ROWS, LMaxRows);
        FLastSavedMaxRows := IntToStr(LMaxRows);
        if Assigned(FFBAgent) then
          FFBAgent.MaxQueryRows := LMaxRows;
      end;

      if (LPorta > 0) and (LPorta <= 65535) then
      begin
        LPortaStr := IntToStr(LPorta);
        LIni.WriteString(INI_SECTION_CONFIG, INI_KEY_PORTA, LPortaStr);
        FLastSavedPorta := LPortaStr;
      end;

      LIni.WriteBool(INI_SECTION_CONFIG, INI_KEY_DEBUG, chkDebug.Checked);
      FLastSavedDebug := chkDebug.Checked;
    finally
      LIni.Free;
    end;
  except
    on E: Exception do
      lblStatus.Caption := 'Erro ao salvar configurações no INI: ' + E.Message;
  end;
end;

function TFrmMainDemo.DetectDefaultFdbPath: string;
var
  LAppDir, LCandidate1, LCandidate2: string;
  LFdbFiles: TArray<string>;
begin
  LAppDir := IncludeTrailingPathDelimiter(ExtractFilePath(ParamStr(0)));
  LCandidate1 := LAppDir + 'TokensToken.FDB';
  if TFile.Exists(LCandidate1) then
    Exit('localhost:' + LCandidate1);

  try
    LFdbFiles := TDirectory.GetFiles(LAppDir, '*.FDB');
    if Length(LFdbFiles) > 0 then
      Exit('localhost:' + LFdbFiles[0]);
  except
  end;

  LCandidate2 := ExpandFileName(LAppDir + '..\..\TokensToken.FDB');
  if TFile.Exists(LCandidate2) then
    Exit('localhost:' + LCandidate2);

  Result := 'localhost:' + LCandidate1;
end;

procedure TFrmMainDemo.FormCreate(Sender: TObject);
var
  LCreatedDefaultRules: Boolean;
begin
  FLLM := TTokensTokenLLMClient.Create;
  FFBAgent := TTokensTokenFirebirdAIAgent.Create(FLLM, False);
  FFBAgent.OnDebugLog :=
    procedure(AKind: TTokensTokenFBAgentDebugKind; const ATitle, ADetails: string)
    begin
      LogDebug(AKind, ATitle, ADetails);
    end;

  FHttpServer := TTokensTokenIAHttpServer.Create;
  LCreatedDefaultRules := FHttpServer.EnsureDefaultMirrorFile(DEMO_DEFAULT_REGRAS_PROMPTSYSTEM);
  FHttpServer.OnRequestStart := HandleHttpRequestStart;
  FHttpServer.OnRequestFinish := HandleHttpRequestFinish;
  FHttpServer.OnContextMirrored := HandleHttpContextMirrored;
  FHttpServer.OnDebugLog := HandleHttpDebugLog;

  if Trim(edtApiKey.Text) = '' then
    edtApiKey.Text := FLLM.ApiKey;
  if GetSelectedModel = '' then
    SetSelectedModel(FLLM.Model);

  FLoadedModelsApiKey := '';
  FLastModelsFetchTick := 0;

  LoadConfigFromIni;
  UpdateDebugUiState;

  FLastDbSignature := '';
  FLastDbSchemaSignature := TTokensTokenFirebirdAIAgent.DbDriverToCode(GetSelectedDbDriver) + '|' +
                            Trim(edtBanco.Text).ToLower;
  FLastFirewallResult := Default(TTokensTokenFirewallPortCheckResult);
  FBusy := False;
  FCancelRequested := False;
  FClosing := False;
  FWindowsShuttingDown := False;

  UpdateWindowCaption;
  if Assigned(miRestaurar) then
    miRestaurar.Caption := 'Abrir ' + GetExeDisplayName;

  trayIcon.BalloonTitle := 'TokensToken Integra IA - ' + GetExeDisplayName;
  trayIcon.Icon.Assign(Application.Icon);
  if trayIcon.Icon.Empty then
    trayIcon.Icon.Handle := LoadIcon(0, IDI_APPLICATION);
  trayIcon.Visible := True;

  LogDebug(adkSystem, 'Aplicação iniciada (Modo Debug ativo)',
    Format('Executável: %s | Modelo inicial: %s | Motor: %s | Banco configurado: %s | INI: %s',
      [ExtractFileName(ParamStr(0)), GetSelectedModel,
       TTokensTokenFirebirdAIAgent.DbDriverToDisplayName(GetSelectedDbDriver),
       Trim(edtBanco.Text), GetIniFilePath]));
  if LCreatedDefaultRules then
    LogDebug(adkSystem,
      'Arquivo ' + TOKENSTOKEN_DEFAULT_MIRROR_FILENAME +
      ' não existia e foi criado automaticamente com perfil básico (Gerente Geral / Comércio Varejista).');
  if FHttpServer.HasMirroredContext then
    LogDebug(adkSystem, 'Contexto espelhado carregado de ' + TOKENSTOKEN_DEFAULT_MIRROR_FILENAME,
      DescribeMirroredContext);

  SyncHttpServerConfig;
  StartHttpApi;
end;

procedure TFrmMainDemo.FormDestroy(Sender: TObject);
begin
  if Assigned(FFrmWebLocalhost) then
    FreeAndNil(FFrmWebLocalhost);
  if Assigned(trayIcon) then
    trayIcon.Visible := False;
  if Assigned(FFBAgent) then
    FFBAgent.OnDebugLog := nil;
  if Assigned(FHttpServer) then
  begin
    FHttpServer.OnRequestStart := nil;
    FHttpServer.OnRequestFinish := nil;
    FHttpServer.OnContextMirrored := nil;
    FHttpServer.OnDebugLog := nil;
    FHttpServer.Stop;
    FHttpServer.Free;
  end;
  FFBAgent.Free;
  FLLM.Free;
end;

procedure TFrmMainDemo.WMQueryEndSession(var Msg: TWMQueryEndSession);
begin
  FWindowsShuttingDown := True;
  inherited;
end;

procedure TFrmMainDemo.MinimizeToTray;
begin
  if HasUnsavedConfigChanges then
    SaveConfigToIni;

  trayIcon.Visible := True;
  Hide;
  trayIcon.BalloonTitle := 'TokensToken Integra IA - ' + GetExeDisplayName;
  trayIcon.BalloonHint :=
    'O servidor HTTP continua ativo em segundo plano.' + sLineBreak +
    'Dê duplo clique no ícone da bandeja para abrir (ou pare a API para sair).';
  trayIcon.BalloonFlags := bfInfo;
  trayIcon.ShowBalloonHint;
  LogDebug(adkSystem,
    'Janela minimizada para a bandeja do sistema (API HTTP segue ativa).');
end;

procedure TFrmMainDemo.RestoreFromTray;
begin
  Show;
  if WindowState = wsMinimized then
    WindowState := wsNormal;
  Application.BringToFront;
  SetForegroundWindow(Handle);
end;

procedure TFrmMainDemo.trayIconDblClick(Sender: TObject);
begin
  RestoreFromTray;
end;

procedure TFrmMainDemo.miRestaurarClick(Sender: TObject);
begin
  RestoreFromTray;
end;

procedure TFrmMainDemo.miPararESairClick(Sender: TObject);
begin
  if Assigned(FHttpServer) and FHttpServer.Active then
    StopHttpApi;
  Close;
end;

procedure TFrmMainDemo.FormCloseQuery(Sender: TObject; var CanClose: Boolean);
begin
  // Enquanto o servidor HTTP estiver ativo (salvo desligamento do Windows),
  // clicar em fechar apenas recolhe o aplicativo para a bandeja do sistema.
  if (not FWindowsShuttingDown) and Assigned(FHttpServer) and FHttpServer.Active then
  begin
    CanClose := False;
    MinimizeToTray;
    Exit;
  end;

  if FBusy then
  begin
    FCancelRequested := True;
    lblStatus.Caption := 'Cancelando requisição em andamento...';
    CanClose := False;
  end
  else
  begin
    FClosing := True;
    if Assigned(trayIcon) then
      trayIcon.Visible := False;
    if HasUnsavedConfigChanges then
      SaveConfigToIni;
    if Assigned(FHttpServer) then
      FHttpServer.Stop;
    CanClose := True;
  end;
end;

procedure TFrmMainDemo.ConfigControlChange(Sender: TObject);
var
  LNewMaxRows: Integer;
begin
  if Sender = edtApiKey then
  begin
    FLoadedModelsApiKey := '';
    FLastModelsFetchTick := 0;
  end;

  if FLoadingConfig or FClosing or (csDestroying in ComponentState) then
    Exit;

  if Sender = edtMaxRows then
  begin
    LNewMaxRows := StrToIntDef(Trim(edtMaxRows.Text), 0);
    if LNewMaxRows > 0 then
    begin
      FMaxQueryRows := LNewMaxRows;
      if Assigned(FFBAgent) then
        FFBAgent.MaxQueryRows := LNewMaxRows;
      if IntToStr(LNewMaxRows) <> FLastSavedMaxRows then
        SaveConfigToIni;
    end;
  end;

  if Assigned(FHttpServer) then
    SyncHttpServerConfig;
end;

procedure TFrmMainDemo.ConfigFieldExit(Sender: TObject);
var
  LApiKey, LModel, LBanco, LDbUser, LDbPass, LMaxRowsStr, LPorta, LNewSchemaSig: string;
  LParsedMaxRows: Integer;
begin
  if FLoadingConfig or FClosing or (csDestroying in ComponentState) then
    Exit;

  if Sender = edtMaxRows then
  begin
    LParsedMaxRows := StrToIntDef(Trim(edtMaxRows.Text), 0);
    if LParsedMaxRows <= 0 then
    begin
      if FMaxQueryRows <= 0 then
        FMaxQueryRows := TOKENSTOKEN_FB_DEFAULT_MAX_QUERY_ROWS;
      FLoadingConfig := True;
      try
        edtMaxRows.Text := IntToStr(FMaxQueryRows);
      finally
        FLoadingConfig := False;
      end;
    end;
  end;

  LApiKey := Trim(edtApiKey.Text);
  LModel := GetSelectedModel;
  LBanco := Trim(edtBanco.Text);
  LDbUser := Trim(edtDbUser.Text);
  LDbPass := edtDbPass.Text;
  LMaxRowsStr := Trim(edtMaxRows.Text);
  LPorta := Trim(edtPortaHttp.Text);

  if (Sender = edtBanco) and (LBanco <> '') and (LBanco <> FLastSavedBanco) then
  begin
    LNewSchemaSig := TTokensTokenFirebirdAIAgent.DbDriverToCode(GetSelectedDbDriver) + '|' + LBanco.ToLower;
    if (FLastDbSchemaSignature <> '') and (FLastDbSchemaSignature <> LNewSchemaSig) then
    begin
      FLastDbSchemaSignature := LNewSchemaSig;
      FLastDbSignature := '';
      PurgeAllCachesAndSessionsOnDatabaseChange(
        Format('Endereço/caminho do banco alterado para %s (%s)',
          [LBanco, TTokensTokenFirebirdAIAgent.DbDriverToDisplayName(GetSelectedDbDriver)]));
      ApplyDbConfigIfChanged;
    end;
  end;

  if ((Sender = edtApiKey) and (LApiKey <> '') and (LApiKey <> FLastSavedApiKey)) or
     ((Sender = cbxModel) and (LModel <> '') and (LModel <> FLastSavedModel)) or
     ((Sender = edtBanco) and (LBanco <> '') and (LBanco <> FLastSavedBanco)) or
     ((Sender = edtDbUser) and ((LDbUser <> '') or (GetSelectedDbDriver = dbdSQLServer)) and (LDbUser <> FLastSavedDbUser)) or
     ((Sender = edtDbPass) and (LDbPass <> FLastSavedDbPass)) or
     ((Sender = edtMaxRows) and (LMaxRowsStr <> '') and (LMaxRowsStr <> FLastSavedMaxRows)) or
     ((Sender = edtPortaHttp) and (LPorta <> FLastSavedPorta)) or
     ((Sender <> edtApiKey) and (Sender <> cbxModel) and
      (Sender <> edtBanco) and (Sender <> edtDbUser) and
      (Sender <> edtDbPass) and (Sender <> edtMaxRows) and
      (Sender <> edtPortaHttp) and
      HasUnsavedConfigChanges) then
  begin
    SaveConfigToIni;
    SyncHttpServerConfig;
    if Sender = edtPortaHttp then
      VerifyFirewallForPort(StrToIntDef(LPorta, TOKENSTOKEN_DEFAULT_HTTP_PORT), True);
  end;
end;

procedure TFrmMainDemo.cbxModelDropDown(Sender: TObject);
const
  CB_SETMINVISIBLE    = $1701;
  MODELS_CACHE_TTL_MS = 10000;
var
  LApiKey, LPrevModel, LModelToSelect: string;
  LModels: TArray<string>;
  LMillisSinceFetch: UInt64;
  I, LIdx: Integer;
begin
  if FBusy or FLoadingConfig or FClosing or (csDestroying in ComponentState) then
    Exit;

  // Se o usuário acabou de digitar/alterar a API Key, salva no INI imediatamente
  if (Trim(edtApiKey.Text) <> '') and (Trim(edtApiKey.Text) <> FLastSavedApiKey) then
    SaveConfigToIni;

  LApiKey := FLastSavedApiKey;
  if LApiKey = '' then
    LApiKey := Trim(edtApiKey.Text);

  if LApiKey = '' then
  begin
    lblStatus.Caption := 'Informe a API Key antes de abrir o seletor de modelos.';
    Exit;
  end;

  LMillisSinceFetch := GetTickCount64 - FLastModelsFetchTick;
  if (FLoadedModelsApiKey = LApiKey) and (FLastModelsFetchTick > 0) and
     (LMillisSinceFetch < MODELS_CACHE_TTL_MS) and (cbxModel.Items.Count > 1) then
    Exit;

  LPrevModel := GetSelectedModel;
  if LPrevModel = '' then
    LPrevModel := FLastSavedModel;

  Screen.Cursor := crHourGlass;
  try
    try
      lblStatus.Caption := 'Buscando modelos disponíveis para a chave salva...';
      lblStatus.Update;

      FLLM.ApiKey := LApiKey;
      LModels := FLLM.ListModels;

      if Length(LModels) = 0 then
      begin
        lblStatus.Caption := 'Nenhum modelo disponível retornado para esta chave.';
        Exit;
      end;

      FLoadingConfig := True;
      try
        cbxModel.Items.BeginUpdate;
        try
          cbxModel.Items.Clear;
          for I := 0 to High(LModels) do
            cbxModel.Items.Add(LModels[I]);
        finally
          cbxModel.Items.EndUpdate;
        end;

        SendMessage(cbxModel.Handle, CB_SETMINVISIBLE,
          Min(cbxModel.DropDownCount, Max(1, cbxModel.Items.Count)), 0);

        LIdx := -1;
        if LPrevModel <> '' then
          LIdx := cbxModel.Items.IndexOf(LPrevModel);
        if (LIdx < 0) and (cbxModel.Items.IndexOf(TOKENSTOKEN_DEFAULT_MODEL) >= 0) then
          LIdx := cbxModel.Items.IndexOf(TOKENSTOKEN_DEFAULT_MODEL);
        if (LIdx < 0) and (cbxModel.Items.Count > 0) then
          LIdx := 0;

        cbxModel.ItemIndex := LIdx;
      finally
        FLoadingConfig := False;
      end;

      FLoadedModelsApiKey := LApiKey;
      FLastModelsFetchTick := GetTickCount64;

      LModelToSelect := GetSelectedModel;
      if LModelToSelect <> '' then
      begin
        FLLM.Model := LModelToSelect;
        if LModelToSelect <> FLastSavedModel then
          SaveConfigToIni;
        SyncHttpServerConfig;
      end;

      lblStatus.Caption := Format('%d modelo(s) disponível(is) para a chave salva.',
        [Length(LModels)]);
      LogDebug(adkSystem,
        Format('Seletor de modelos: %d modelo(s) retornado(s) pela API', [Length(LModels)]),
        string.Join(', ', LModels));
    except
      on E: Exception do
      begin
        FLoadedModelsApiKey := '';
        FLastModelsFetchTick := 0;
        if (LPrevModel <> '') and (cbxModel.Items.Count = 0) then
          SetSelectedModel(LPrevModel);
        lblStatus.Caption := 'Não foi possível buscar os modelos da chave: ' + E.Message;
        LogDebug(adkError, 'Falha ao consultar /v1/models para a API Key', E.Message);
      end;
    end;
  finally
    Screen.Cursor := crDefault;
  end;
end;

procedure TFrmMainDemo.chkDebugClick(Sender: TObject);
begin
  if FLoadingConfig or FClosing or (csDestroying in ComponentState) then
    Exit;

  UpdateDebugUiState;
  SaveConfigToIni;
  if chkDebug.Checked then
    LogDebug(adkSystem, 'Modo Debug ativado pelo usuário.');
end;

procedure TFrmMainDemo.UpdateDebugUiState;
begin
  pnlDebug.Visible := chkDebug.Checked;
  splDebug.Visible := chkDebug.Checked;
  if chkDebug.Checked then
    splDebug.Top := pnlDebug.Top - splDebug.Height;
end;

class function TFrmMainDemo.DebugKindToTag(AKind: TTokensTokenFBAgentDebugKind): string;
begin
  case AKind of
    adkSystem:     Result := 'SISTEMA';
    adkThinking:   Result := 'PENSAMENTO';
    adkToolCall:   Result := 'TOOL CALL';
    adkToolResult: Result := 'TOOL OK';
    adkToolError:  Result := 'ERRO TOOL';
    adkError:      Result := 'ERRO';
  else
    Result := 'DEBUG';
  end;
end;

procedure TFrmMainDemo.AppendDebugEntry(AKind: TTokensTokenFBAgentDebugKind;
  const ATitle, ADetails: string);
var
  LStamp, LTag, LBlock: string;
begin
  if FClosing or (csDestroying in ComponentState) or (not Assigned(mmoDebug)) then
    Exit;
  if not chkDebug.Checked then
    Exit;

  LStamp := FormatDateTime('hh:nn:ss.zzz', Now);
  LTag := DebugKindToTag(AKind);

  LBlock := Format('[%s] [%s] %s', [LStamp, LTag, ATitle.Trim]);
  if ADetails.Trim <> '' then
    LBlock := LBlock + sLineBreak + AdjustLineBreaks(ADetails.Trim, tlbsCRLF);
  LBlock := LBlock + sLineBreak + StringOfChar('·', 72) + sLineBreak;

  mmoDebug.SelStart := mmoDebug.GetTextLen;
  mmoDebug.SelLength := 0;
  mmoDebug.SelText := LBlock;
  SendMessage(mmoDebug.Handle, EM_SCROLLCARET, 0, 0);
end;

procedure TFrmMainDemo.LogDebug(AKind: TTokensTokenFBAgentDebugKind;
  const ATitle: string; const ADetails: string);
var
  LTitleCopy, LDetailsCopy: string;
  LKindCopy: TTokensTokenFBAgentDebugKind;
begin
  if FClosing or (csDestroying in ComponentState) then
    Exit;

  if TThread.CurrentThread.ThreadID = MainThreadID then
    AppendDebugEntry(AKind, ATitle, ADetails)
  else
  begin
    LKindCopy := AKind;
    LTitleCopy := ATitle;
    LDetailsCopy := ADetails;
    TThread.Queue(nil,
      procedure
      begin
        AppendDebugEntry(LKindCopy, LTitleCopy, LDetailsCopy);
      end);
  end;
end;

procedure TFrmMainDemo.btnCopiarDebugClick(Sender: TObject);
begin
  if mmoDebug.GetTextLen > 0 then
  begin
    Clipboard.AsText := mmoDebug.Text;
    lblStatus.Caption := 'Log de debug copiado para a área de transferência.';
  end
  else
    lblStatus.Caption := 'O console de debug está vazio.';
end;

procedure TFrmMainDemo.btnLimparDebugClick(Sender: TObject);
begin
  mmoDebug.Clear;
  lblStatus.Caption := 'Console de debug limpo.';
end;

procedure TFrmMainDemo.HandleHttpDebugLog(const ARemoteIP: string;
  AKind: TTokensTokenFBAgentDebugKind; const ATitle, ADetails: string);
begin
  LogDebug(AKind, ATitle, ADetails);
end;

procedure TFrmMainDemo.cbxModelSelect(Sender: TObject);
var
  LModel: string;
begin
  if FLoadingConfig or FClosing or (csDestroying in ComponentState) then
    Exit;

  LModel := GetSelectedModel;
  if LModel <> '' then
  begin
    FLLM.Model := LModel;
    if LModel <> FLastSavedModel then
      SaveConfigToIni;
    SyncHttpServerConfig;
    if not FBusy then
      lblStatus.Caption := 'Modelo selecionado e salvo: ' + LModel;
  end;
end;

procedure TFrmMainDemo.cbxTipoBancoSelect(Sender: TObject);
var
  LNewDriver: TTokensTokenDbDriver;
  LOldDriverName, LNewDriverName: string;
begin
  if FLoadingConfig or FClosing or (csDestroying in ComponentState) or FBusy then
    Exit;

  LNewDriver := GetSelectedDbDriver;
  if LNewDriver = FCurrentDriver then
  begin
    UpdateDatabaseDriverUiLabels;
    Exit;
  end;

  LOldDriverName := TTokensTokenFirebirdAIAgent.DbDriverToDisplayName(FCurrentDriver);
  LNewDriverName := TTokensTokenFirebirdAIAgent.DbDriverToDisplayName(LNewDriver);

  // Salva os campos atuais no perfil do banco anterior antes de alternar
  case FCurrentDriver of
    dbdMySQL:
      begin
        FMySQLBancoProfile := Trim(edtBanco.Text);
        FMySQLUserProfile := Trim(edtDbUser.Text);
        FMySQLPassProfile := edtDbPass.Text;
        FMySQLVendorLib := FVendorLib;
      end;
    dbdPostgreSQL:
      begin
        FPostgreSQLBancoProfile := Trim(edtBanco.Text);
        FPostgreSQLUserProfile := Trim(edtDbUser.Text);
        FPostgreSQLPassProfile := edtDbPass.Text;
        FPostgreSQLVendorLib := FVendorLib;
      end;
    dbdSQLServer:
      begin
        FSQLServerBancoProfile := Trim(edtBanco.Text);
        FSQLServerUserProfile := Trim(edtDbUser.Text);
        FSQLServerPassProfile := edtDbPass.Text;
        FSQLServerVendorLib := FVendorLib;
      end;
  else
    FFirebirdBancoProfile := Trim(edtBanco.Text);
    FFirebirdUserProfile := Trim(edtDbUser.Text);
    FFirebirdPassProfile := edtDbPass.Text;
    FFirebirdVendorLib := FVendorLib;
  end;

  FLoadingConfig := True;
  try
    FCurrentDriver := LNewDriver;
    UpdateDatabaseDriverUiLabels;
    case LNewDriver of
      dbdMySQL:
        begin
          if FMySQLBancoProfile = '' then
            FMySQLBancoProfile := 'localhost:3306/meu_banco';
          if FMySQLUserProfile = '' then
            FMySQLUserProfile := TOKENSTOKEN_MYSQL_DEFAULT_USER;
          edtBanco.Text := FMySQLBancoProfile;
          edtDbUser.Text := FMySQLUserProfile;
          edtDbPass.Text := FMySQLPassProfile;
          FVendorLib := FMySQLVendorLib;
        end;
      dbdPostgreSQL:
        begin
          if FPostgreSQLBancoProfile = '' then
            FPostgreSQLBancoProfile := 'localhost:5432/meu_banco';
          if FPostgreSQLUserProfile = '' then
            FPostgreSQLUserProfile := TOKENSTOKEN_PG_DEFAULT_USER;
          edtBanco.Text := FPostgreSQLBancoProfile;
          edtDbUser.Text := FPostgreSQLUserProfile;
          edtDbPass.Text := FPostgreSQLPassProfile;
          FVendorLib := FPostgreSQLVendorLib;
        end;
      dbdSQLServer:
        begin
          if FSQLServerBancoProfile = '' then
            FSQLServerBancoProfile := '(localdb)\MSSQLLocalDB/BANCO_TESTE_ACBR';
          edtBanco.Text := FSQLServerBancoProfile;
          edtDbUser.Text := FSQLServerUserProfile;
          edtDbPass.Text := FSQLServerPassProfile;
          FVendorLib := FSQLServerVendorLib;
        end;
    else
      if FFirebirdBancoProfile = '' then
        FFirebirdBancoProfile := DetectDefaultFdbPath;
      if FFirebirdUserProfile = '' then
        FFirebirdUserProfile := TOKENSTOKEN_FB_DEFAULT_USER;
      if FFirebirdPassProfile = '' then
        FFirebirdPassProfile := TOKENSTOKEN_FB_DEFAULT_PASS;
      edtBanco.Text := FFirebirdBancoProfile;
      edtDbUser.Text := FFirebirdUserProfile;
      edtDbPass.Text := FFirebirdPassProfile;
      FVendorLib := FFirebirdVendorLib;
    end;
  finally
    FLoadingConfig := False;
  end;

  FLastDbSignature := '';
  FLastDbSchemaSignature := TTokensTokenFirebirdAIAgent.DbDriverToCode(LNewDriver) + '|' +
                            Trim(edtBanco.Text).ToLower;

  // Limpa 100% dos caches, estruturas inspecionadas, histórico LLM e sessões HTTP
  PurgeAllCachesAndSessionsOnDatabaseChange(
    Format('Motor alterado de %s para %s (%s)',
      [LOldDriverName, LNewDriverName, Trim(edtBanco.Text)]));

  ApplyDbConfigIfChanged;
  SaveConfigToIni;
  SyncHttpServerConfig;
  UpdateWindowCaption;
  lblStatus.Caption := Format(
    'Banco alterado para %s — caches e sessões anteriores foram limpos.',
    [LNewDriverName]);
end;

procedure TFrmMainDemo.SyncHttpServerConfig;
var
  LHttpCfg: TTokensTokenHttpRuntimeConfig;
  LModel: string;
begin
  if not Assigned(FHttpServer) then
    Exit;

  LModel := GetSelectedModel;
  if LModel = '' then
    LModel := TOKENSTOKEN_DEFAULT_MODEL;

  LHttpCfg := Default(TTokensTokenHttpRuntimeConfig);
  LHttpCfg.LLMApiKey := Trim(edtApiKey.Text);
  LHttpCfg.LLMModel := LModel;
  LHttpCfg.LLMBaseURL := TOKENSTOKEN_DEFAULT_BASE_URL;
  LHttpCfg.UseFirebird := chkUsarBanco.Checked;
  LHttpCfg.FirebirdConfig := BuildCurrentDbConfig;
  if FMaxQueryRows > 0 then
    LHttpCfg.MaxQueryRows := FMaxQueryRows
  else
    LHttpCfg.MaxQueryRows := TOKENSTOKEN_FB_DEFAULT_MAX_QUERY_ROWS;
  LHttpCfg.MaxFieldTextLength := TOKENSTOKEN_FB_DEFAULT_MAX_FIELD_TEXT_LEN;
  FHttpServer.UpdateConfig(LHttpCfg);

  if Assigned(FFrmWebLocalhost) and FFrmWebLocalhost.Visible then
    FFrmWebLocalhost.NotifyServerStateChanged;
end;

procedure TFrmMainDemo.UpdateFirewallUiBadge(const ACheck: TTokensTokenFirewallPortCheckResult);
var
  LHintText: string;
begin
  if (not Assigned(pnlFirewallStatus)) or (not Assigned(lblFirewallStatus)) then
    Exit;

  if ACheck.Port = 0 then
  begin
    pnlFirewallStatus.Color := clBtnFace;
    lblFirewallStatus.Font.Color := clGrayText;
    lblFirewallStatus.Caption := 'Firewall: porta inválida';
  end
  else if ACheck.IsOpen then
  begin
    pnlFirewallStatus.Color := $00E9F5E8; // Verde suave
    lblFirewallStatus.Font.Color := $00327D2E; // Verde escuro
    lblFirewallStatus.Caption := Format('Firewall: Porta %d ABERTA', [ACheck.Port]);
  end
  else if ACheck.StatusKind = fwsRestrictedToExe then
  begin
    pnlFirewallStatus.Color := $00E0F3FF; // Âmbar suave
    lblFirewallStatus.Font.Color := $000051E6; // Laranja escuro
    lblFirewallStatus.Caption := Format('Firewall: Restr. EXE (%d)', [ACheck.Port]);
  end
  else
  begin
    pnlFirewallStatus.Color := $00EEECFD; // Vermelho suave
    lblFirewallStatus.Font.Color := $002828C6; // Vermelho alerta
    lblFirewallStatus.Caption := Format('Firewall: Porta %d FECHADA', [ACheck.Port]);
  end;

  LHintText := ACheck.Details.Trim;
  if LHintText <> '' then
    LHintText := LHintText + sLineBreak + '(Clique para verificar novamente o Firewall)'
  else
    LHintText := 'Clique para verificar se a porta TCP está liberada no Firewall do Windows';

  pnlFirewallStatus.Hint := LHintText;
  lblFirewallStatus.Hint := LHintText;
end;

function TFrmMainDemo.VerifyFirewallForPort(APort: Integer;
  ALogToDebug: Boolean): TTokensTokenFirewallPortCheckResult;
begin
  if (APort <= 0) or (APort > 65535) then
  begin
    Result := Default(TTokensTokenFirewallPortCheckResult);
    Result.Port := 0;
    Result.IsOpen := False;
    Result.StatusKind := fwsCheckError;
    Result.Summary := 'Porta HTTP inválida';
    Result.Details := 'Informe uma porta TCP entre 1 e 65535.';
  end
  else if Assigned(FHttpServer) and (FHttpServer.Port = Word(APort)) then
    Result := FHttpServer.GetFirewallStatus(True)
  else
    Result := TTokensTokenIAHttpServer.CheckInboundPortFirewall(Word(APort));

  FLastFirewallResult := Result;
  UpdateFirewallUiBadge(Result);

  if ALogToDebug then
  begin
    if Result.IsOpen then
      LogDebug(adkSystem, 'Verificação do Firewall: ' + Result.Summary, Result.Details)
    else
      LogDebug(adkError, 'ATENÇÃO - Firewall: ' + Result.Summary, Result.Details);
  end;
end;

procedure TFrmMainDemo.FirewallStatusClick(Sender: TObject);
var
  LPort: Integer;
  LCheck: TTokensTokenFirewallPortCheckResult;
begin
  LPort := StrToIntDef(Trim(edtPortaHttp.Text), TOKENSTOKEN_DEFAULT_HTTP_PORT);
  LCheck := VerifyFirewallForPort(LPort, True);
  lblStatus.Caption := 'Firewall verificado: ' + LCheck.Summary;

  if LCheck.IsOpen then
    MessageDlg(LCheck.Summary + sLineBreak + sLineBreak + LCheck.Details,
      mtInformation, [mbOK], 0)
  else
    MessageDlg(LCheck.Summary + sLineBreak + sLineBreak + LCheck.Details,
      mtWarning, [mbOK], 0);
end;

procedure TFrmMainDemo.UpdateHttpUiState;
var
  LHint: string;
begin
  if Assigned(FHttpServer) and FHttpServer.Active then
  begin
    btnToggleHttp.Caption := 'Parar API';
    edtPortaHttp.Enabled := False;
    edtEndpointUrl.Text := 'POST ' + FHttpServer.GetPrimaryEndpointURL;
    if Assigned(miAlternarApiTray) then
      miAlternarApiTray.Caption := 'Parar API HTTP';
    if Assigned(trayIcon) then
    begin
      LHint := Format('%s - Ativo (%s)', [GetExeDisplayName, FHttpServer.GetPrimaryEndpointURL]);
      if (FLastFirewallResult.Port > 0) and (not FLastFirewallResult.IsOpen) then
        LHint := LHint + ' [Firewall fechado]';
      if LHint.Length > 120 then
        LHint := LHint.Substring(0, 120);
      trayIcon.Hint := LHint;
    end;
  end
  else
  begin
    btnToggleHttp.Caption := 'Iniciar API';
    edtPortaHttp.Enabled := not FBusy;
    edtEndpointUrl.Text := 'Servidor HTTP parado';
    if Assigned(miAlternarApiTray) then
      miAlternarApiTray.Caption := 'Iniciar API HTTP';
    if Assigned(trayIcon) then
      trayIcon.Hint := GetExeDisplayName + ' - API HTTP parada';
  end;
end;

procedure TFrmMainDemo.StartHttpApi;
var
  LPort: Integer;
  LFwCheck: TTokensTokenFirewallPortCheckResult;
  LStatusMsg: string;
begin
  LPort := StrToIntDef(Trim(edtPortaHttp.Text), TOKENSTOKEN_DEFAULT_HTTP_PORT);
  if (LPort <= 0) or (LPort > 65535) then
  begin
    ShowMessage('Informe uma porta HTTP válida (1 a 65535).');
    Exit;
  end;

  SyncHttpServerConfig;
  try
    FHttpServer.Start(Word(LPort), TOKENSTOKEN_DEFAULT_BIND_IP);
    LFwCheck := VerifyFirewallForPort(LPort, True);
    UpdateHttpUiState;

    LStatusMsg := 'API HTTP ativa em ' + FHttpServer.GetPrimaryEndpointURL;
    if LFwCheck.IsOpen then
      LStatusMsg := LStatusMsg + Format(' | Firewall: Porta %d aberta', [LPort])
    else if LFwCheck.StatusKind = fwsRestrictedToExe then
      LStatusMsg := LStatusMsg +
        Format(' | ATENÇÃO: Porta %d restrita a .exe no Firewall (libere manualmente por porta)', [LPort])
    else
      LStatusMsg := LStatusMsg +
        Format(' | ATENÇÃO: Porta %d NÃO liberada no Firewall (libere manualmente por porta)', [LPort]);

    if FHttpServer.HasMirroredContext then
      LStatusMsg := LStatusMsg + ' | ' + DescribeMirroredContext;

    lblStatus.Caption := LStatusMsg;
    LogDebug(adkSystem, 'Servidor HTTP ativo em ' + FHttpServer.GetPrimaryEndpointURL);
    if Assigned(FFrmWebLocalhost) then
      FFrmWebLocalhost.UpdateServerPort(FHttpServer.Port);
  except
    on E: Exception do
    begin
      VerifyFirewallForPort(LPort, True);
      UpdateHttpUiState;
      lblStatus.Caption := 'Não foi possível iniciar a API na porta ' + IntToStr(LPort) + ': ' + E.Message;
      LogDebug(adkError, 'Falha ao iniciar servidor HTTP na porta ' + IntToStr(LPort), E.Message);
    end;
  end;
end;

procedure TFrmMainDemo.StopHttpApi;
begin
  FHttpServer.Stop;
  UpdateHttpUiState;
  lblStatus.Caption := 'API HTTP parada.';
  if Assigned(FFrmWebLocalhost) and FFrmWebLocalhost.Visible then
    FFrmWebLocalhost.NotifyServerStateChanged;
end;

procedure TFrmMainDemo.btnToggleHttpClick(Sender: TObject);
begin
  if FHttpServer.Active then
    StopHttpApi
  else
    StartHttpApi;
end;

procedure TFrmMainDemo.btnWebLocalhostClick(Sender: TObject);
var
  LPort: Integer;
begin
  if not Visible then
    RestoreFromTray;

  if Assigned(FHttpServer) and (not FHttpServer.Active) then
    StartHttpApi;

  if Assigned(FHttpServer) and FHttpServer.Active then
    LPort := FHttpServer.Port
  else
    LPort := StrToIntDef(Trim(edtPortaHttp.Text), TOKENSTOKEN_DEFAULT_HTTP_PORT);

  if (LPort <= 0) or (LPort > 65535) then
    LPort := TOKENSTOKEN_DEFAULT_HTTP_PORT;

  if not Assigned(FFrmWebLocalhost) then
    FFrmWebLocalhost := TFrmWebLocalhostDemo.Create(nil);

  FFrmWebLocalhost.OpenSideBySide(Self, Word(LPort), not FFrmWebLocalhost.Visible);
  LogDebug(adkSystem,
    Format('Cliente Web Localhost (TEdgeBrowser) aberto lado a lado em http://127.0.0.1:%d',
      [LPort]));
end;

procedure TFrmMainDemo.HandleHttpRequestStart(const ARemoteIP, APrompt: string);
var
  LIP: string;
begin
  LIP := ARemoteIP;
  LogDebug(adkSystem, Format('Nova requisição HTTP recebida de %s', [LIP]),
    'Pergunta: ' + APrompt);
  TThread.Queue(nil,
    procedure
    begin
      if FClosing or (csDestroying in ComponentState) then
        Exit;
      lblStatus.Caption := Format('API Externa (%s): processando pergunta...', [LIP]);
    end);
end;

procedure TFrmMainDemo.HandleHttpRequestFinish(const AInfo: TTokensTokenHttpExchangeInfo);
var
  LCopy: TTokensTokenHttpExchangeInfo;
begin
  LCopy := AInfo;
  if LCopy.Success then
    LogDebug(adkSystem,
      Format('API HTTP (%s) finalizada com sucesso em %d ms [Tokens=%d]',
        [LCopy.RemoteIP, LCopy.DurationMs, LCopy.TotalTokens]))
  else
    LogDebug(adkError,
      Format('API HTTP (%s) retornou erro após %d ms',
        [LCopy.RemoteIP, LCopy.DurationMs]),
      LCopy.ErrorMessage);

  TThread.Queue(nil,
    procedure
    begin
      if FClosing or (csDestroying in ComponentState) then
        Exit;

      if LCopy.Success then
      begin
        if not FBusy then
        begin
          if mmoResposta.GetTextLen > 0 then
            AppendToMemo(sLineBreak);
          AppendToMemo(Format('Você [API %s]: %s', [LCopy.RemoteIP, LCopy.Prompt]) +
            sLineBreak + 'IA: ');
          if LCopy.Thinking.Trim <> '' then
            AppendToMemo(LCopy.Thinking.Trim + sLineBreak + sLineBreak);
          AppendToMemo(LCopy.Answer + sLineBreak + StringOfChar('-', 60) + sLineBreak);
        end;

        lblStatus.Caption := Format('API Externa (%s) concluída em %d ms - Tokens: %d',
          [LCopy.RemoteIP, LCopy.DurationMs, LCopy.TotalTokens]);
      end
      else
      begin
        lblStatus.Caption := Format('API Externa (%s) falhou: %s',
          [LCopy.RemoteIP, LCopy.ErrorMessage]);
      end;
    end);
end;

function TFrmMainDemo.DescribeMirroredContext: string;
var
  LPromptSys: string;
  LArts: TArray<TTokensTokenKnowledgeArticle>;
begin
  Result := '';
  if not Assigned(FHttpServer) then
    Exit;

  FHttpServer.GetMirroredContext(LPromptSys, LArts);
  if (LPromptSys.Trim <> '') and (Length(LArts) > 0) then
    Result := Format('Prompt System + %d artigo(s) (%s)',
      [Length(LArts), TOKENSTOKEN_DEFAULT_MIRROR_FILENAME])
  else if Length(LArts) > 0 then
    Result := Format('%d artigo(s) espelhado(s) da Web', [Length(LArts)])
  else if LPromptSys.Trim <> '' then
    Result := 'Prompt System ativo (' + TOKENSTOKEN_DEFAULT_MIRROR_FILENAME + ')';
end;

procedure TFrmMainDemo.HandleHttpContextMirrored(
  const ARemoteIP, APromptSystem: string; AArticleCount: Integer);
var
  LIP, LPrompt: string;
  LCount: Integer;
begin
  LIP := ARemoteIP;
  LPrompt := APromptSystem.Trim;
  LCount := AArticleCount;
  TThread.Queue(nil,
    procedure
    var
      LDesc: string;
    begin
      if FClosing or (csDestroying in ComponentState) or FBusy then
        Exit;

      if (LPrompt <> '') and (LCount > 0) then
        LDesc := Format('Prompt System + %d artigo(s)', [LCount])
      else if LCount > 0 then
        LDesc := Format('%d artigo(s)', [LCount])
      else if LPrompt <> '' then
        LDesc := 'Prompt System'
      else
        LDesc := 'contexto vazio';

      lblStatus.Caption := Format(
        'Espelhamento automático (%s): %s salvos em %s',
        [LIP, LDesc, TOKENSTOKEN_DEFAULT_MIRROR_FILENAME]);
      LogDebug(adkSystem,
        Format('Espelhamento Web recebido de %s -> salvo em %s',
          [LIP, TOKENSTOKEN_DEFAULT_MIRROR_FILENAME]),
        LDesc);
    end);
end;

function TFrmMainDemo.BuildCurrentDbConfig: TTokensTokenFirebirdConfig;
begin
  case GetSelectedDbDriver of
    dbdMySQL:
      Result := TTokensTokenFirebirdConfig.CreateMySQLDefault(Trim(edtBanco.Text));
    dbdPostgreSQL:
      Result := TTokensTokenFirebirdConfig.CreatePostgreSQLDefault(Trim(edtBanco.Text));
    dbdSQLServer:
      Result := TTokensTokenFirebirdConfig.CreateSQLServerDefault(Trim(edtBanco.Text));
  else
    Result := TTokensTokenFirebirdConfig.CreateDefault(Trim(edtBanco.Text));
  end;
  Result.UserName := Trim(edtDbUser.Text);
  Result.Password := edtDbPass.Text;
  Result.VendorLib := FVendorLib;
end;

procedure TFrmMainDemo.ApplyDbConfigIfChanged;
var
  LConfig: TTokensTokenFirebirdConfig;
  LSig, LSchemaSig: string;
begin
  LConfig := BuildCurrentDbConfig;
  LSig := TTokensTokenFirebirdAIAgent.DbDriverToCode(LConfig.Driver) + '|' +
          LConfig.Server + '|' + IntToStr(LConfig.Port) + '|' +
          LConfig.Database + '|' + LConfig.UserName + '|' + LConfig.Password + '|' +
          LConfig.VendorLib;
  LSchemaSig := TTokensTokenFirebirdAIAgent.DbDriverToCode(LConfig.Driver) + '|' +
                LConfig.Database.Trim.ToLower;
  if LSig <> FLastDbSignature then
  begin
    if (FLastDbSchemaSignature <> '') and (FLastDbSchemaSignature <> LSchemaSig) then
      PurgeAllCachesAndSessionsOnDatabaseChange(
        Format('Troca de banco (%s -> %s)', [FLastDbSchemaSignature, LSchemaSig]));
    FLastDbSchemaSignature := LSchemaSig;
    FFBAgent.ConfigureDatabase(LConfig);
    FLastDbSignature := LSig;
    UpdateWindowCaption;
  end;
end;

procedure TFrmMainDemo.SetBusyState(ABusy: Boolean; const AStatusText: string);
begin
  FBusy := ABusy;
  edtPergunta.Enabled := not ABusy;
  edtApiKey.Enabled := not ABusy;
  cbxModel.Enabled := not ABusy;
  if Assigned(cbxTipoBanco) then
    cbxTipoBanco.Enabled := not ABusy;
  edtBanco.Enabled := not ABusy;
  edtDbUser.Enabled := not ABusy;
  edtDbPass.Enabled := not ABusy;
  btnTestarBanco.Enabled := not ABusy;
  chkStream.Enabled := not ABusy;
  chkUsarBanco.Enabled := not ABusy;
  edtMaxRows.Enabled := not ABusy;
  btnEnviar.Enabled := not ABusy;
  btnLimpar.Enabled := not ABusy;
  btnParar.Enabled := ABusy;
  UpdateHttpUiState;

  if AStatusText <> '' then
    lblStatus.Caption := AStatusText;
end;

procedure TFrmMainDemo.AppendToMemo(const AText: string);
var
  LNormalized: string;
begin
  if (AText = '') or FClosing or (csDestroying in ComponentState) then
    Exit;

  LNormalized := AdjustLineBreaks(AText, tlbsCRLF);
  mmoResposta.SelStart := mmoResposta.GetTextLen;
  mmoResposta.SelLength := 0;
  mmoResposta.SelText := LNormalized;
  SendMessage(mmoResposta.Handle, EM_SCROLLCARET, 0, 0);
end;

procedure TFrmMainDemo.TruncateMemoTo(APos: Integer);
var
  LCurLen: Integer;
begin
  if FClosing or (csDestroying in ComponentState) then
    Exit;

  LCurLen := mmoResposta.GetTextLen;
  if (APos >= 0) and (APos < LCurLen) then
  begin
    mmoResposta.SelStart := APos;
    mmoResposta.SelLength := LCurLen - APos;
    mmoResposta.SelText := '';
    SendMessage(mmoResposta.Handle, EM_SCROLLCARET, 0, 0);
  end;
end;

procedure TFrmMainDemo.btnTestarBancoClick(Sender: TObject);
var
  LTables, LViews, LProcs: Integer;
  LInfo, LDbLabel: string;
begin
  if FBusy then
    Exit;

  LDbLabel := TTokensTokenFirebirdAIAgent.DbDriverToDisplayName(GetSelectedDbDriver);
  try
    if HasUnsavedConfigChanges then
      SaveConfigToIni;
    FLastDbSignature := '';
    ApplyDbConfigIfChanged;
    SyncHttpServerConfig;
    FFBAgent.TestConnection(LTables, LViews, LProcs, LInfo);
    UpdateWindowCaption(FFBAgent.EngineVersion);
    if Assigned(FHttpServer) and (FFBAgent.EngineVersion <> '') then
      FHttpServer.SetDetectedFirebirdVersion(FFBAgent.EngineVersion);
    lblStatus.Caption := Format('Conectado ao %s - %d tabelas, %d views e %d rotinas.',
      [LInfo, LTables, LViews, LProcs]);
    LogDebug(adkSystem, 'Teste de conexão ' + LDbLabel + ' bem-sucedido',
      Format('%s | Tabelas: %d | Views: %d | Rotinas: %d',
        [LInfo, LTables, LViews, LProcs]));
    ShowMessage(Format('Conexão realizada com sucesso!' + sLineBreak +
      '%s' + sLineBreak +
      'Tabelas: %d' + sLineBreak +
      'Views: %d' + sLineBreak +
      'Procedures/Functions: %d',
      [LInfo, LTables, LViews, LProcs]));
  except
    on E: Exception do
    begin
      lblStatus.Caption := 'Falha ao conectar no ' + LDbLabel + '.';
      LogDebug(adkError, 'Falha ao testar conexão com ' + LDbLabel + ' (' + E.ClassName + ')',
        E.Message);
      ShowMessage('Erro ao conectar no banco ' + LDbLabel + ':' + sLineBreak + E.Message);
    end;
  end;
end;

procedure TFrmMainDemo.edtPerguntaKeyPress(Sender: TObject; var Key: Char);
begin
  if Key = #13 then
  begin
    Key := #0;
    if btnEnviar.Enabled then
      EnviarPergunta;
  end;
end;

procedure TFrmMainDemo.btnEnviarClick(Sender: TObject);
begin
  EnviarPergunta;
end;

procedure TFrmMainDemo.btnPararClick(Sender: TObject);
begin
  if FBusy then
  begin
    FCancelRequested := True;
    btnParar.Enabled := False;
    lblStatus.Caption := 'Interrompendo resposta...';
  end;
end;

procedure TFrmMainDemo.btnLimparClick(Sender: TObject);
begin
  if FBusy then
    Exit;
  FFBAgent.ClearConversation;
  FHttpServer.ClearAllSessions;
  mmoResposta.Clear;
  lblStatus.Caption := 'Histórico limpo.';
  if edtPergunta.CanFocus then
    edtPergunta.SetFocus;
end;

procedure TFrmMainDemo.EnviarPergunta;
var
  LPergunta, LApiKey, LModel, LMirroredPromptSys: string;
  LMirroredArticles: TArray<TTokensTokenKnowledgeArticle>;
  LUsarStream, LUsarBanco: Boolean;
  LEntryStartPos, I: Integer;
begin
  if FBusy then
    Exit;

  LPergunta := Trim(edtPergunta.Text);
  if LPergunta = '' then
  begin
    lblStatus.Caption := 'Digite uma pergunta antes de enviar.';
    if edtPergunta.CanFocus then
      edtPergunta.SetFocus;
    Exit;
  end;

  LApiKey := Trim(edtApiKey.Text);
  if LApiKey = '' then
  begin
    ShowMessage('Informe sua API Key (TOKENS_TOKEN_KEY) no campo superior.');
    if edtApiKey.CanFocus then
      edtApiKey.SetFocus;
    Exit;
  end;

  LModel := GetSelectedModel;
  if LModel = '' then
    LModel := TOKENSTOKEN_DEFAULT_MODEL;

  LUsarBanco := chkUsarBanco.Checked;
  LUsarStream := chkStream.Checked;

  LMirroredPromptSys := '';
  SetLength(LMirroredArticles, 0);
  if Assigned(FHttpServer) then
    FHttpServer.GetMirroredContext(LMirroredPromptSys, LMirroredArticles);

  if LUsarBanco then
  begin
    if Trim(edtBanco.Text) = '' then
    begin
      case GetSelectedDbDriver of
        dbdMySQL:
          ShowMessage('Informe o banco MySQL (ex.: localhost:3306/meu_banco).');
        dbdPostgreSQL:
          ShowMessage('Informe o banco PostgreSQL (ex.: localhost:5432/meu_banco).');
        dbdSQLServer:
          ShowMessage('Informe o banco SQL Server (ex.: (localdb)\MSSQLLocalDB/BANCO_TESTE_ACBR ou localhost\SQLEXPRESS/meu_banco).');
      else
        ShowMessage('Informe o caminho do banco Firebird (.FDB).');
      end;
      if edtBanco.CanFocus then
        edtBanco.SetFocus;
      Exit;
    end;
    ApplyDbConfigIfChanged;
    FFBAgent.MaxQueryRows := Max(1, FMaxQueryRows);
    FFBAgent.MaxFieldTextLength := TOKENSTOKEN_FB_DEFAULT_MAX_FIELD_TEXT_LEN;
    FFBAgent.ExtraBusinessRules := LMirroredPromptSys;
    FFBAgent.SetArticles(LMirroredArticles);
  end
  else
  begin
    FLLM.ClearTools;
    FLLM.SystemPrompt :=
      'Você é um assistente prestativo integrado a um sistema Delphi. ' +
      'Responda sempre em português de forma clara, direta e sem exibir blocos SQL ou erros internos.' +
      sLineBreak + sLineBreak + TTokensTokenLLMClient.BuildCurrentDateContextBlock;
    if LMirroredPromptSys.Trim <> '' then
      FLLM.SystemPrompt := FLLM.SystemPrompt + sLineBreak + sLineBreak + LMirroredPromptSys.Trim;
    for I := 0 to High(LMirroredArticles) do
      FLLM.SystemPrompt := FLLM.SystemPrompt + sLineBreak + sLineBreak +
        '[' + LMirroredArticles[I].Code + '] ' + LMirroredArticles[I].Title + ':' +
        sLineBreak + LMirroredArticles[I].Content;
  end;

  FLLM.ApiKey := LApiKey;
  FLLM.Model := LModel;
  if HasUnsavedConfigChanges then
    SaveConfigToIni;
  SyncHttpServerConfig;
  FCancelRequested := False;

  LEntryStartPos := mmoResposta.GetTextLen;
  edtPergunta.Clear;
  if LEntryStartPos > 0 then
    AppendToMemo(sLineBreak);
  AppendToMemo('Você: ' + LPergunta + sLineBreak + 'IA: ');

  LogDebug(adkSystem,
    Format('Nova pergunta no Demo [Modelo=%s | Banco=%s (%s) | Stream=%s]',
      [LModel,
       TTokensTokenFirebirdAIAgent.DbDriverToDisplayName(GetSelectedDbDriver),
       BoolToStr(LUsarBanco, True), BoolToStr(LUsarStream, True)]),
    'Pergunta: ' + LPergunta);

  SetBusyState(True, 'Consultando ' + LModel + '...');

  TTask.Run(
    procedure
    var
      LResp: TTokensTokenLLMResponse;
      LErrMsg, LResumoStatus: string;
      LChunkProc: TTokensTokenLLMStreamChunkProc;
      LStepLogProc: TTokensTokenFBAgentLogProc;
    begin
      try
        LChunkProc :=
          procedure(const ADelta: string; var AAbort: Boolean)
          var
            LChunk: string;
          begin
            if FCancelRequested then
            begin
              AAbort := True;
              Exit;
            end;
            LChunk := ADelta;
            TThread.Queue(nil,
              procedure
              begin
                AppendToMemo(LChunk);
              end);
          end;

        LStepLogProc :=
          procedure(const ALogMessage: string)
          var
            LLog: string;
          begin
            LLog := ALogMessage;
            TThread.Queue(nil,
              procedure
              begin
                if not FClosing then
                  lblStatus.Caption := LLog;
              end);
          end;

        if LUsarBanco then
        begin
          LResp := FFBAgent.Ask(
            LPergunta,
            LUsarStream,
            LChunkProc,
            LStepLogProc,
            function: Boolean
            begin
              Result := FCancelRequested;
            end
          );
        end
        else
        begin
          LogDebug(adkSystem,
            Format('Modo Chat Direto (sem banco de dados) | SystemPrompt: %d chars',
              [FLLM.SystemPrompt.Length]));
          if LUsarStream then
            LResp := FLLM.Chat(LPergunta, True, LChunkProc)
          else
            LResp := FLLM.Chat(LPergunta, False);

          if LResp.ReasoningContent.Trim <> '' then
            LogDebug(adkThinking, 'Pensamento / Reasoning (Chat Direto)',
              LResp.ReasoningContent.Trim);
          LogDebug(adkSystem,
            Format('Chat Direto concluído | Tokens: prompt=%d, completion=%d, total=%d',
              [LResp.Usage.PromptTokens, LResp.Usage.CompletionTokens, LResp.Usage.TotalTokens]));
        end;

        if (not LResp.Aborted) and (not FCancelRequested) then
          FLLM.CompactHistoryDeterministic(
            TOKENSTOKEN_SESSION_MAX_MESSAGES,
            TOKENSTOKEN_SESSION_KEEP_RECENT
          );

        TThread.Queue(nil,
          procedure
          begin
            if FClosing or (csDestroying in ComponentState) then
              Exit;

            if LUsarBanco and (FFBAgent.EngineVersion <> '') then
            begin
              UpdateWindowCaption(FFBAgent.EngineVersion);
              if Assigned(FHttpServer) then
                FHttpServer.SetDetectedFirebirdVersion(FFBAgent.EngineVersion);
            end;

            if not LUsarStream then
            begin
              if LResp.ReasoningContent.Trim <> '' then
                AppendToMemo(LResp.ReasoningContent.Trim + sLineBreak + sLineBreak);
              AppendToMemo(LResp.Content);
            end;

            if LResp.Aborted or FCancelRequested then
            begin
              AppendToMemo(sLineBreak + StringOfChar('-', 60) + sLineBreak);
              LResumoStatus := 'Interrompido pelo usuário.';
            end
            else
            begin
              AppendToMemo(sLineBreak + StringOfChar('-', 60) + sLineBreak);
              if LResp.Usage.TotalTokens > 0 then
                LResumoStatus := Format('Concluído (%s) - Tokens totais: %d',
                  [LModel, LResp.Usage.TotalTokens])
              else
                LResumoStatus := Format('Concluído (%s).', [LModel]);
            end;

            SetBusyState(False, LResumoStatus);
            if edtPergunta.CanFocus then
              edtPergunta.SetFocus;
          end);
      except
        on E: ETokensTokenLLMException do
        begin
          LErrMsg := E.Message;
          if not LUsarBanco then
            LogDebug(adkError,
              Format('Erro na API LLM (HTTP %d): %s', [E.StatusCode, E.Message]),
              E.RawResponse);
          TThread.Queue(nil,
            procedure
            begin
              if FClosing or (csDestroying in ComponentState) then
                Exit;
              TruncateMemoTo(LEntryStartPos);
              edtPergunta.Text := LPergunta;
              SetBusyState(False, 'Não foi possível concluir a solicitação: ' + LErrMsg);
              if edtPergunta.CanFocus then
                edtPergunta.SetFocus;
            end);
        end;
        on E: Exception do
        begin
          LErrMsg := E.Message;
          if not LUsarBanco then
            LogDebug(adkError, 'Exceção (' + E.ClassName + ')', E.Message);
          TThread.Queue(nil,
            procedure
            begin
              if FClosing or (csDestroying in ComponentState) then
                Exit;
              TruncateMemoTo(LEntryStartPos);
              edtPergunta.Text := LPergunta;
              SetBusyState(False, 'Não foi possível concluir a solicitação: ' + LErrMsg);
              if edtPergunta.CanFocus then
                edtPergunta.SetFocus;
            end);
        end;
      end;
    end);
end;

end.
